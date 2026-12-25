use crate::{
    cmd,
    connection::Connection,
    db::{Db, DbDropGuard},
    errors::WalrusError,
    frame::FrameRef,
};
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time;

/// Tcp listening and initialization of per-connection state.
struct Listener {
    /// `DbDropGuard` -- when listener is dropped, the drop method on `DbDropGuard` is called.
    /// This cleans up the background task for purging expired keys.
    db_holder: DbDropGuard,
    listener: TcpListener,
    /// Limit the max number of connections.
    /// A `Semaphore` is used to limit the max number of connections. Permit is required
    /// from semaphore before attempting to accept a new connection. Must wait for one
    /// if none are available.
    ///
    /// Permit is returned to semaphore when connection is dropped.
    limit_connections: Arc<Semaphore>,
}

/// Per connection handler. Reads requests from `connection` and applies commands.
struct Handler {
    db: Db,
    connection: Connection,
}

const MAX_CONNECTIONS: usize = 10000;

/// Run the server.
///
/// Accepts connections from the listener given as argument.
/// A task is spawned is to handle each connection.
pub async fn run(
    listener: TcpListener,
    port: i16,
    read_buffer_size: Option<u16>,
    write_buffer_size: Option<u16>,
) {
    // Create a listener state instance.
    let mut server = Listener {
        db_holder: DbDropGuard::new(),
        listener,
        limit_connections: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
    };

    // Run the server, accepting inbound connections.
    server
        .run(port, read_buffer_size, write_buffer_size)
        .await
        .unwrap();
}

impl Listener {
    async fn run(
        &mut self,
        port: i16,
        read_buffer_size: Option<u16>,
        write_buffer_size: Option<u16>,
    ) -> Result<(), WalrusError> {
        println!("Accepting inbound connections at port {}", port);
        loop {
            // Get a permit to accept the connection ensuring number of active connections
            // don't exceed `MAX_CONNECTIONS`.
            // Wait if permit not available immediately.
            // `acquire_owned` returns error when the semaphore has been closed, which is
            // never the case here so `unwrap` is safe.
            let permit = self
                .limit_connections
                .clone()
                .acquire_owned()
                .await
                .unwrap();

            // Since `accept` attempts error handling by itself, an error here is not
            // recoverable.
            let socket = self.accept().await?;

            // Per connection handler.
            let mut handler = Handler {
                db: self.db_holder.get_db(),
                connection: Connection::new(socket, read_buffer_size, write_buffer_size),
            };

            // Spawn a new task to process the connection.
            tokio::spawn(async move {
                // Process the connection, prints error if any.
                if let Err(err) = handler.run().await {
                    println!("connection error, {err}");
                }
                // Drop the permit after the task is completed, returning the permit back to
                // the semaphore.
                drop(permit);
            });
        }
    }

    /// Accept inbound connection.
    ///
    /// On success TcpStream is returned, else the execution of accept is paused for
    /// 1 second, then 2 seconds after second failed accept and so on doubling until
    /// 64 seconds. After 6th failed attempt to accept, an error is returned.
    async fn accept(&mut self) -> Result<TcpStream, WalrusError> {
        // Initial sleep time if accept fails.
        let mut sleep_time = 1;

        // Accept loop
        loop {
            match self.listener.accept().await {
                Ok((socket, _)) => {
                    // Disables Nagle's algorithm, thereby sending the packet instantly instead of
                    // waiting for more data to send in a single larger packet.
                    socket.set_nodelay(true)?;
                    return Ok(socket);
                }
                Err(err) => {
                    if sleep_time > 64 {
                        // Failed too many times, return error.
                        return Err(err.into());
                    }
                }
            }

            // Pause execution for atleast `sleep_time` seconds.
            time::sleep(Duration::from_secs(sleep_time)).await;

            // Double the `sleep_time`.
            sleep_time *= 2;
        }
    }
}

impl Handler {
    async fn run(&mut self) -> Result<(), WalrusError> {
        loop {
            // Wait for a complete frame in the read buffer without splitting it.
            let frame_len = match self.connection.read_frame_len().await? {
                Some(len) => len,
                // Peer closed the connection. Nothing to do further.
                None => return Ok(()),
            };

            let outcome = {
                let (buf, mut writer) = self.connection.split_frame_and_writer(frame_len);
                let mut cursor = Cursor::new(buf);
                match FrameRef::parse(&mut cursor) {
                    Ok(frame) => cmd::dispatch_frame_ref(frame, &self.db, &mut writer),
                    Err(e) => Err(e.into()),
                }
            };
            self.connection.advance_buffer(frame_len);

            let result = match outcome {
                Ok(Some(blpop)) => blpop.execute(&self.db, &mut self.connection).await,
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            };

            if let Err(e) = result {
                match e {
                    WalrusError::Internal(err) => return Err(WalrusError::Internal(err)),
                    err => self
                        .connection
                        .write_error_frame(WalrusError::get_msg(&err)),
                }
            }

            // Flush the write buffer if there are no more pipelined commands
            // already buffered.
            if !self.connection.has_buffered_frame() {
                self.connection.flush().await?;
            }
        }
    }
}

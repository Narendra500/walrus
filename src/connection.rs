use std::io::{self, Cursor};

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::db::Data;
use crate::errors::WalrusError;
use crate::frame::Frame;

/// Lightweight wrapper over a connection's write buffer so responses can be written
/// while simultaneously borrowing the connection's read buffer.
pub(crate) struct ResponseWriter<'a>(pub(crate) &'a mut BytesMut);

impl ResponseWriter<'_> {
    pub(crate) fn write_array_header(&mut self, len: usize) {
        self.0.put_u8(b'*');
        self.write_decimal(len as i64);
    }

    /// Write all items of an Iterator with borrowed `Data` items to the write_buffer.
    pub(crate) fn write_data_array<'a>(&mut self, items: impl Iterator<Item = &'a Data>, len: usize) {
        self.write_array_header(len);
        for data in items {
            self.write_data(data);
        }
    }

    /// Write all items of an Iterator with owned `Data` items to the write_buffer.
    pub(crate) fn write_data_array_owned(&mut self, items: impl Iterator<Item = Data>, len: usize) {
        self.write_array_header(len);
        for data in items {
            self.write_data(&data);
        }
    }

    /// Write a bulk string directly from a borrowed byte slice with zero allocation.
    pub(crate) fn write_bulk_bytes(&mut self, val: &[u8]) {
        self.0.put_u8(b'$');
        self.write_decimal(val.len() as i64);
        self.0.put_slice(val);
        self.0.put_slice(b"\r\n");
    }

    /// Write an `i64` formatted as a RESP bulk string with zero heap allocation.
    pub(crate) fn write_bulk_int(&mut self, val: i64) {
        let mut buf = itoa::Buffer::new();
        let printed = buf.format(val);
        self.write_bulk_bytes(printed.as_bytes());
    }

    /// Write an `f64` formatted as a RESP bulk string with zero heap allocation.
    pub(crate) fn write_bulk_double(&mut self, val: f64) {
        if val.is_infinite() {
            if val.is_sign_positive() {
                self.write_bulk_bytes(b"inf");
            } else {
                self.write_bulk_bytes(b"-inf");
            }
            return;
        } else if val.is_nan() {
            self.write_bulk_bytes(b"nan");
            return;
        }

        let mut buffer = ryu::Buffer::new();
        let printed: &str = buffer.format(val);
        self.write_bulk_bytes(printed.as_bytes());
    }

    /// Write a `Data` item to the write_buffer.
    /// # Panics
    /// This functions panics if Data::Array(_) item is passed as data.
    pub(crate) fn write_data(&mut self, data: &Data) {
        match data {
            Data::InlineBytes(val) => {
                self.write_bulk_bytes(val);
            }
            Data::Bytes(val) => {
                self.write_bulk_bytes(val);
            }
            Data::InlineString(val) => {
                self.0.put_u8(b'+');
                self.0.put_slice(val);
                self.0.put_slice(b"\r\n");
            }
            Data::String(val) => {
                self.0.put_u8(b'+');
                self.0.put_slice(val);
                self.0.put_slice(b"\r\n");
            }
            Data::Integer(val) => {
                self.0.put_u8(b':');
                self.write_decimal(*val);
            }
            Data::Double(val) => self.write_double(*val),
            Data::Array(_) => {
                unreachable!("nested arrays are not supported!");
            }
        }
    }

    pub(crate) fn write_error_frame(&mut self, error: &str) {
        self.0.put_u8(b'-');
        self.0.put_slice(error.as_bytes());
        self.0.put_slice(b"\r\n");
    }

    pub(crate) fn write_null_frame(&mut self) {
        self.0.put_slice(b"$-1\r\n");
    }

    /// Write a double value to the stream.
    pub(crate) fn write_double(&mut self, val: f64) {
        if val.is_infinite() {
            if val.is_sign_positive() {
                self.0.put_slice(b",inf\r\n");
            } else {
                self.0.put_slice(b"-inf\r\n");
            }
            return;
        } else if val.is_nan() {
            self.0.put_slice(b",nan\r\n");
            return;
        }

        self.0.put_u8(b',');

        let mut buffer = ryu::Buffer::new();
        let printed: &str = buffer.format(val);

        self.0.put_slice(printed.as_bytes());
        self.0.put_slice(b"\r\n");
    }

    /// Writes a decimal frame to the stream.
    pub(crate) fn write_decimal(&mut self, val: i64) {
        let mut buf = itoa::Buffer::new();
        let printed = buf.format(val);

        self.0.put_slice(printed.as_bytes());
        self.0.put_slice(b"\r\n");
    }
}

/// Send and receive `Frame` values from a remote peer.
///
/// To send frames, the frame is first encoded into the write buffer.
/// The contents of the write buffer are then written to the socket.
#[derive(Debug)]
pub struct Connection {
    stream: TcpStream,
    // Buffer for reading frames.
    buffer: BytesMut,
    // Buffer for writing frames.
    write_buffer: BytesMut,
}

impl Connection {
    /// create a new `Connection` to read and write to and from `TcpStream` using read and write
    /// buffers. The default initial size for the buffers is 16KB.
    /// There is no hard limit on how large the buffers can get.
    ///
    /// example:
    ///
    /// let socket = TcpStream::connect("127.0.0.1:6379").await?;
    ///
    /// let conn = Connection::new(socket, Some(32), Some(32));
    /// // intializes a new `Connection` with 32KB initial read and write buffers.
    pub fn new(
        socket: TcpStream,
        read_buffer_size: Option<u16>,
        write_buffer_size: Option<u16>,
    ) -> Connection {
        Connection {
            stream: socket,
            // defaults to 16KB buffers.
            buffer: BytesMut::with_capacity(read_buffer_size.unwrap_or(16) as usize * 1024),
            write_buffer: BytesMut::with_capacity(write_buffer_size.unwrap_or(16) as usize * 1024),
        }
    }

    /// Flush the write buffer to the TCP stream.
    /// Only performs I/O if the write buffer is non-empty.
    pub async fn flush(&mut self) -> io::Result<()> {
        if !self.write_buffer.is_empty() {
            self.stream.write_all(&self.write_buffer).await?;
            self.write_buffer.clear();
        }
        Ok(())
    }

    /// Check if the read buffer already contains a complete frame.
    /// Used by the server to decide whether to flush the write buffer —
    /// if more pipelined commands are buffered, we skip the flush to batch
    /// responses into a single syscall.
    pub fn has_buffered_frame(&self) -> bool {
        let mut buf = Cursor::new(&self.buffer[..]);
        Frame::check(&mut buf).is_ok()
    }

    /// Loops until enough data is available to read a frame from the buffer.
    /// Any remaining data is left untouched for next `read_frame`.
    ///
    /// Returns the frame parsed from `parse_frame` if frame is read successfuly
    /// else if connection is closed such that buffer was empty (no broken frame)
    /// then `None` is returned. Otherwise, `Error` is returned.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>, WalrusError> {
        loop {
            // Try to parse a frame. If enough data is buffered a frame is returned.
            if let Some(frame) = self.parse_frame()? {
                return Ok(Some(frame));
            }

            // Not enough buffered data to parse a full frame.
            // flush the current contents of the buffer to stream.
            self.flush().await?;

            // Wait for client to send more data
            // If number of bytes read into buffer is 0, then the stream has ended.
            if 0 == self.stream.read_buf(&mut self.buffer).await? {
                // If the stream ended with no data in the buffer it is a clean shutdown.
                // Else it ended while sending a frame.
                if self.buffer.is_empty() {
                    return Ok(None);
                } else {
                    return Err(WalrusError::ConnectionClosed);
                }
            }
        }
    }

    /// Tries to parse a frame from the buffer. Parsed data is returned and
    /// removed from buffer. Ok(None) is returned if not enough data is buffered
    /// yet. Err is returned in case of invalid frame format.
    pub fn parse_frame(&mut self) -> Result<Option<Frame>, WalrusError> {
        // Wrap the cursor in buffer to track current location in the buffer.
        // Location starts from 0 when new cursor instance is created.
        let mut buf = Cursor::new(&self.buffer[..]);

        // Parse the frame, necessary datastructures are allocated and frame
        // is returned.
        //
        // If the encoded frame is invalid, an error is returned.
        match Frame::check(&mut buf) {
            // Full frame is available to parse.
            // len is inclusive of \r\n
            Ok(len) => {
                let frame_data = self.buffer.split_to(len);
                let mut frozen_data = frame_data.freeze();
                let frame = Frame::parse(&mut frozen_data)?;
                return Ok(Some(frame));
            }
            // Not enough data in the buffer to parse a full frame. More data must arrive
            // from the socket.
            //
            // Err is not returned as `Incomplete` 'error' is expected during the application
            // runtime.
            Err(crate::frame::Error::Incomplete) => Ok(None),
            // An unexpected error occured while parsing the frame. The connection will be closed.
            Err(e) => Err(e.into()),
        }
    }

    /// Loops until a complete frame is buffered and returns its byte length without splitting
    /// the read buffer. Returns `Ok(None)` on clean EOF.
    pub(crate) async fn read_frame_len(&mut self) -> Result<Option<usize>, WalrusError> {
        loop {
            let mut buf = Cursor::new(&self.buffer[..]);
            match Frame::check(&mut buf) {
                Ok(len) => return Ok(Some(len)),
                Err(crate::frame::Error::Incomplete) => {}
                Err(e) => return Err(e.into()),
            }

            self.flush().await?;

            if 0 == self.stream.read_buf(&mut self.buffer).await? {
                if self.buffer.is_empty() {
                    return Ok(None);
                } else {
                    return Err(WalrusError::ConnectionClosed);
                }
            }
        }
    }

    /// Borrows the first `len` bytes of the read buffer alongside a writer for the write buffer.
    pub(crate) fn split_frame_and_writer(&mut self, len: usize) -> (&[u8], ResponseWriter<'_>) {
        (&self.buffer[..len], ResponseWriter(&mut self.write_buffer))
    }

    /// Consumes `len` bytes from the front of the read buffer.
    pub(crate) fn advance_buffer(&mut self, len: usize) {
        self.buffer.advance(len);
    }

    /// Write a single `Frame` to the stream.
    ///
    /// Nested array's not supported as of yet.
    pub fn write_frame(&mut self, frame: &Frame) {
        match frame {
            Frame::Array(val) => {
                self.write_buffer.put_u8(b'*');
                self.write_decimal(val.len() as i64);

                let iter = val.iter();

                for frame in iter {
                    self.write_val(frame);
                }
            }
            // frame is a literal. Encode using helper function for writing frame literals to the
            // stream.
            _ => self.write_val(frame),
        }
    }

    /// Write a frame literal (non array) to the stream.
    pub fn write_val(&mut self, frame: &Frame) {
        match frame {
            Frame::Simple(message) => {
                self.write_buffer.put_u8(b'+');
                self.write_buffer.put_slice(&message);
                self.write_buffer.put_slice(b"\r\n");
            }
            Frame::Error(err) => {
                self.write_buffer.put_u8(b'-');
                self.write_buffer.put_slice(err.as_bytes());
                self.write_buffer.put_slice(b"\r\n");
            }
            Frame::Integer(val) => {
                self.write_buffer.put_u8(b':');
                self.write_decimal(*val);
            }
            Frame::Double(val) => {
                self.write_double(*val);
            }
            Frame::Null => {
                self.write_buffer.put_slice(b"$-1\r\n");
            }
            Frame::Bulk(message) => {
                let message_len = message.len();

                self.write_buffer.put_u8(b'$');
                self.write_decimal(message_len as i64);
                self.write_buffer.put_slice(message);
                self.write_buffer.put_slice(b"\r\n");
            }
            Frame::Array(_) => unreachable!(),
        }
    }

    /// Write all items of an Iterator with borrowed `Data` items to the write_buffer.
    pub fn write_data_array<'a>(&mut self, items: impl Iterator<Item = &'a Data>, len: usize) {
        ResponseWriter(&mut self.write_buffer).write_data_array(items, len);
    }

    /// Write all items of an Iterator with owned `Data` items to the write_buffer.
    pub fn write_data_array_owned(&mut self, items: impl Iterator<Item = Data>, len: usize) {
        ResponseWriter(&mut self.write_buffer).write_data_array_owned(items, len);
    }

    /// Write a bulk string directly from a borrowed byte slice with zero allocation.
    pub fn write_bulk_bytes(&mut self, val: &[u8]) {
        ResponseWriter(&mut self.write_buffer).write_bulk_bytes(val);
    }

    /// Write an `i64` formatted as a RESP bulk string with zero heap allocation.
    pub fn write_bulk_int(&mut self, val: i64) {
        ResponseWriter(&mut self.write_buffer).write_bulk_int(val);
    }

    /// Write an `f64` formatted as a RESP bulk string with zero heap allocation.
    pub fn write_bulk_double(&mut self, val: f64) {
        ResponseWriter(&mut self.write_buffer).write_bulk_double(val);
    }

    /// Write a `Data` item to the write_buffer.
    /// # Panics
    /// This functions panics if Data::Array(_) item is passed as data.
    pub fn write_data(&mut self, data: &Data) {
        ResponseWriter(&mut self.write_buffer).write_data(data);
    }

    pub fn write_error_frame(&mut self, error: &str) {
        ResponseWriter(&mut self.write_buffer).write_error_frame(error);
    }

    pub fn write_null_frame(&mut self) {
        ResponseWriter(&mut self.write_buffer).write_null_frame();
    }

    /// Write a double value to the stream.
    pub fn write_double(&mut self, val: f64) {
        ResponseWriter(&mut self.write_buffer).write_double(val);
    }

    /// Writes a decimal frame to the stream.
    pub fn write_decimal(&mut self, val: i64) {
        ResponseWriter(&mut self.write_buffer).write_decimal(val);
    }
}

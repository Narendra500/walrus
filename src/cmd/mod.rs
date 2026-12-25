mod ping;
pub use ping::Ping;

mod set;
pub use set::Set;

mod get;
pub use get::Get;

mod rpush;
pub use rpush::RPush;

mod lpush;
pub use lpush::LPush;

mod lpop;
pub use lpop::LPop;

mod blpop;
pub use blpop::BLPop;

mod llen;
pub use llen::LLen;

mod lrange;
pub use lrange::LRange;

mod wtype;
pub use wtype::Type;

mod info;
pub use info::Info;

use std::time::Duration;

use crate::{
    chunked_vector::ChunkedVec,
    connection::{Connection, ResponseWriter},
    db::{Data, Db, optimize_storage},
    errors::WalrusError,
    frame::{Frame, FrameRef},
    parse::{self, Parse, ParseError},
};

pub enum Command {
    Ping(Ping),
    Set(Set),
    Get(Get),
    RPush(RPush),
    LPush(LPush),
    LPop(LPop),
    BLPop(BLPop),
    LLen(LLen),
    LRange(LRange),
    Type(Type),
    Info(Info),
    Unknown(String),
}

impl Command {
    /// Parse a command from a frame.
    /// `Frame` must be of type Frame::Array(Frame)
    pub fn from_frame(frame: Frame) -> Result<Command, WalrusError> {
        // Convert the frame into a frame iterator using `Parse`.
        let mut parse = Parse::new(frame)?;

        // Command names are case insensitive, hence the given command will be compared using
        // case-insensitive comparison.
        let command_name = parse.next_bytes()?;

        let command = if command_name.eq_ignore_ascii_case(b"ping") {
            Command::Ping(Ping::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"set") {
            Command::Set(Set::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"get") {
            Command::Get(Get::parse_frame(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"rpush") {
            Command::RPush(RPush::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"lpush") {
            Command::LPush(LPush::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"lpop") {
            Command::LPop(LPop::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"blpop") {
            Command::BLPop(BLPop::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"llen") {
            Command::LLen(LLen::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"lrange") {
            Command::LRange(LRange::parse_frame(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"type") {
            Command::Type(Type::parse_frames(&mut parse)?)
        } else if command_name.eq_ignore_ascii_case(b"info") {
            Command::Info(Info::parse_frames(&mut parse)?)
        } else {
            Command::Unknown(String::from_utf8_lossy(&command_name[..]).to_string())
        };

        Ok(command)
    }

    /// Execute the command.
    ///
    /// The response is sent to client.
    pub async fn execute(self, db: &Db, conn: &mut Connection) -> Result<(), WalrusError> {
        match self {
            Command::Ping(cmd) => cmd.execute(conn).await,
            Command::Set(cmd) => cmd.execute(db, conn).await,
            Command::Get(cmd) => cmd.execute(db, conn).await,
            Command::RPush(cmd) => cmd.execute(db, conn).await,
            Command::LPush(cmd) => cmd.execute(db, conn).await,
            Command::LPop(cmd) => cmd.execute(db, conn).await,
            Command::BLPop(cmd) => cmd.execute(db, conn).await,
            Command::LLen(cmd) => cmd.execute(db, conn).await,
            Command::LRange(cmd) => cmd.execute(db, conn).await,
            Command::Type(cmd) => cmd.execute(db, conn).await,
            Command::Info(cmd) => cmd.execute(conn).await,
            Command::Unknown(cmd) => {
                conn.write_error_frame(format!("unknown command {cmd}").as_str());
                Ok(())
            }
        }
    }
}

/// Dispatch a borrowed `FrameRef` directly against `db` and `writer` with zero read-buffer
/// splitting. Returns `Ok(Some(blpop))` only for `BLPOP`, which needs to `.await` after the
/// read buffer is advanced.
pub(crate) fn dispatch_frame_ref(
    frame: FrameRef<'_>,
    db: &Db,
    writer: &mut ResponseWriter<'_>,
) -> Result<Option<BLPop>, WalrusError> {
    let FrameRef::Array(mut args) = frame else {
        return Err(format!("protocol error; expected array, got {frame:?}").into());
    };

    if args.is_empty() {
        return Err(ParseError::EndOfStream.into());
    }

    let command_name = args[0]
        .as_bytes()
        .ok_or_else(|| format!("protocol error; expected simple or bulk string frame"))?;
    let rest = &args[1..];

    if command_name.eq_ignore_ascii_case(b"ping") {
        let msg = match rest.first() {
            Some(f) => Some(f.as_bytes().ok_or_else(|| {
                format!("protocol error; expected simple or bulk string frame, got {f:?}")
            })?),
            None => None,
        };
        writer.write_bulk_bytes(msg.unwrap_or(b"PONG"));
    } else if command_name.eq_ignore_ascii_case(b"set") {
        let key = req_bytes(rest, 0)?;
        let val = req_bytes(rest, 1)?;
        let expire = match rest.get(2) {
            Some(opt_frame) => {
                let opt = opt_frame.as_bytes().ok_or_else(|| {
                    format!(
                        "protocol error; expected simple or bulk string frame, got {opt_frame:?}"
                    )
                })?;
                if opt.eq_ignore_ascii_case(b"ex") {
                    let secs = req_int(rest, 3)?;
                    Some(Duration::from_secs(secs as u64))
                } else if opt.eq_ignore_ascii_case(b"px") {
                    let ms = req_int(rest, 3)?;
                    Some(Duration::from_millis(ms as u64))
                } else {
                    return Err("walrus only supports expiration option for `SET`".into());
                }
            }
            None => None,
        };
        let value = optimize_storage(val);
        db.set(key, value, expire);
        writer.write_bulk_bytes(b"OK");
    } else if command_name.eq_ignore_ascii_case(b"get") {
        let key = req_bytes(rest, 0)?;
        match db.get_ref(key) {
            Some(entry) => match &entry.data {
                Data::Array(_) => {
                    writer.write_error_frame(WalrusError::WrongType.get_msg());
                    return Err(WalrusError::WrongType);
                }
                Data::InlineBytes(bytes) => writer.write_bulk_bytes(bytes),
                Data::Bytes(bytes) => writer.write_bulk_bytes(bytes),
                Data::Integer(integer) => writer.write_bulk_int(*integer),
                Data::Double(double) => writer.write_bulk_double(*double),
                Data::InlineString(_) | Data::String(_) => writer.write_data(&entry.data),
            },
            None => writer.write_null_frame(),
        }
    } else if command_name.eq_ignore_ascii_case(b"rpush")
        || command_name.eq_ignore_ascii_case(b"lpush")
    {
        let is_lpush = command_name.eq_ignore_ascii_case(b"lpush");
        let mut iter = args.drain(1..);
        let key_frame = iter.next().ok_or(ParseError::EndOfStream)?;
        let key = key_frame.as_bytes().ok_or_else(|| {
            format!("protocol error; expected simple or bulk string frame, got {key_frame:?}")
        })?;

        if let Some(mut entry) = db.get_mut(key) {
            match &mut entry.data {
                Data::Array(list) => {
                    for item in iter {
                        let data = item.into_data().map_err(WalrusError::Internal)?;
                        if is_lpush {
                            list.push_front(data);
                        } else {
                            list.push_back(data);
                        }
                    }
                    writer.write_data(&Data::Integer(list.len() as i64));
                }
                _ => writer.write_error_frame(WalrusError::WrongType.get_msg()),
            }
        } else {
            let mut list = Box::new(ChunkedVec::new());
            for item in iter {
                let data = item.into_data().map_err(WalrusError::Internal)?;
                if is_lpush {
                    list.push_front(data);
                } else {
                    list.push_back(data);
                }
            }
            let list_len = list.len();
            db.set(key, Data::Array(list), None);
            writer.write_data(&Data::Integer(list_len as i64));
            db.notify_blocked(key);
        }
    } else if command_name.eq_ignore_ascii_case(b"lpop") {
        let key = req_bytes(rest, 0)?;
        let count = rest.get(1).and_then(FrameRef::as_i64).unwrap_or(1);

        if let Some(mut entry) = db.get_mut(key) {
            match &mut entry.data {
                Data::Array(list) => {
                    let len = list.len() as i64;
                    let count = count.min(len);

                    if count < 0 {
                        writer.write_error_frame("value is out of range, must be positive");
                    } else if count == 0 {
                        writer.write_data_array(std::iter::empty(), 0);
                    } else if count == 1 {
                        writer.write_data(&list.pop_front().unwrap());
                    } else {
                        writer.write_data_array_owned(
                            list.drain_front(count as usize),
                            count as usize,
                        );
                    }
                }
                _ => writer.write_error_frame(WalrusError::WrongType.get_msg()),
            }
        } else {
            writer.write_null_frame();
        }
    } else if command_name.eq_ignore_ascii_case(b"blpop") {
        return Ok(Some(parse_blpop_ref(rest)?));
    } else if command_name.eq_ignore_ascii_case(b"llen") {
        let key = req_bytes(rest, 0)?;
        if let Some(entry) = db.get_ref(key) {
            match &entry.data {
                Data::Array(list) => writer.write_data(&Data::Integer(list.len() as i64)),
                _ => writer.write_error_frame(WalrusError::WrongType.get_msg()),
            }
        } else {
            writer.write_data(&Data::Integer(0));
        }
    } else if command_name.eq_ignore_ascii_case(b"lrange") {
        let key = req_bytes(rest, 0)?;
        let start_arg = req_int(rest, 1)?;
        let end_arg = req_int(rest, 2)?;

        if let Some(entry) = db.get_ref(key) {
            match &entry.data {
                Data::Array(list) => {
                    let len = list.len() as i64;
                    let mut start_index = if start_arg < 0 {
                        len + start_arg
                    } else {
                        start_arg
                    };
                    let mut end_index = if end_arg < 0 { len + end_arg } else { end_arg };
                    start_index = std::cmp::max(0, start_index);
                    end_index = std::cmp::min(len - 1, end_index);

                    if start_index > end_index || start_index >= len {
                        writer.write_data_array(std::iter::empty(), 0);
                    } else {
                        writer.write_data_array(
                            list.range(start_index as usize..=end_index as usize),
                            (end_index - start_index + 1) as usize,
                        );
                    }
                }
                _ => writer.write_error_frame(WalrusError::WrongType.get_msg()),
            }
        } else {
            writer.write_data_array(std::iter::empty(), 0);
        }
    } else if command_name.eq_ignore_ascii_case(b"type") {
        let key = req_bytes(rest, 0)?;
        if let Some(entry) = db.get_ref(key) {
            match entry.data {
                Data::InlineBytes(_)
                | Data::Bytes(_)
                | Data::Integer(_)
                | Data::Double(_)
                | Data::InlineString(_)
                | Data::String(_) => {
                    writer.write_bulk_bytes(b"string");
                }
                Data::Array(_) => writer.write_bulk_bytes(b"list"),
            }
        } else {
            writer.write_bulk_bytes(b"none");
        }
    } else if command_name.eq_ignore_ascii_case(b"info") {
        let is_memory = match rest.first() {
            None => true,
            Some(f) => {
                let s = f.as_bytes().ok_or_else(|| {
                    format!("protocol error; expected simple or bulk string frame, got {f:?}")
                })?;
                s.eq_ignore_ascii_case(b"memory")
                    || s.eq_ignore_ascii_case(b"all")
                    || s.eq_ignore_ascii_case(b"default")
            }
        };
        if is_memory {
            let response_str = Info::get_memory_info();
            writer.write_bulk_bytes(response_str.as_bytes());
        } else {
            writer.write_bulk_bytes(b"");
        }
    } else {
        writer.write_error_frame(
            format!("unknown command {}", String::from_utf8_lossy(command_name)).as_str(),
        );
    }

    Ok(None)
}

fn req_bytes<'a>(args: &[FrameRef<'a>], idx: usize) -> Result<&'a [u8], WalrusError> {
    let frame = args.get(idx).ok_or(ParseError::EndOfStream)?;
    frame.as_bytes().ok_or_else(|| {
        format!("protocol error; expected simple or bulk string frame, got {frame:?}").into()
    })
}

fn req_int(args: &[FrameRef<'_>], idx: usize) -> Result<i64, WalrusError> {
    let frame = args.get(idx).ok_or(ParseError::EndOfStream)?;
    match frame {
        FrameRef::Integer(i) => Ok(*i),
        FrameRef::Simple(b) | FrameRef::Bulk(b) => {
            parse::extract_i64(b).ok_or_else(|| "protocol error; invalid number".into())
        }
        other => Err(format!("protocol error; expected Integer frame, got {other:?}").into()),
    }
}

fn parse_blpop_ref(args: &[FrameRef<'_>]) -> Result<BLPop, WalrusError> {
    let mut keys = Vec::with_capacity(args.len().saturating_sub(1));
    for (idx, frame) in args.iter().enumerate() {
        let is_last = idx + 1 == args.len();
        match frame {
            FrameRef::Simple(b) | FrameRef::Bulk(b) => {
                if is_last {
                    if let Some(i) = parse::extract_i64_strict(b) {
                        return Ok(BLPop::from_slices(&keys, i as f64));
                    } else if let Some(f) = parse::extract_f64(b) {
                        return Ok(BLPop::from_slices(&keys, f));
                    } else {
                        return Err("protocol error; last item must be the timeout".into());
                    }
                }
                keys.push(*b);
            }
            FrameRef::Integer(t) => {
                if keys.is_empty() {
                    return Err("protocol error; No keys specified in BLPOP".into());
                }
                if !is_last {
                    return Err(
                        "protocol error; data item after timeout not allowed in BLPOP".into(),
                    );
                }
                return Ok(BLPop::from_slices(&keys, *t as f64));
            }
            FrameRef::Double(t) => {
                if keys.is_empty() {
                    return Err("protocol error; No keys specified in BLPOP".into());
                }
                if !is_last {
                    return Err(
                        "protocol error; data item after timeout not allowed in BLPOP".into(),
                    );
                }
                return Ok(BLPop::from_slices(&keys, *t));
            }
            FrameRef::Error(err) => {
                return Err(WalrusError::Internal(
                    String::from_utf8_lossy(err).into_owned(),
                ));
            }
            FrameRef::Null => return Err("protocol error; null not allowed in BLPOP".into()),
            FrameRef::Array(_) => return Err("protocol error; array not allowed in BLPOP".into()),
        }
    }

    Err(ParseError::ConnectionClosed.into())
}

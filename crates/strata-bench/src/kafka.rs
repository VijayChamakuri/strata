use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, RwLock};
use tokio::time::timeout;

use crate::workload::LogDriver;

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const CLIENT_ID: &str = "strata-bench";
const API_PRODUCE: i16 = 0;
const API_FETCH: i16 = 1;
const API_METADATA: i16 = 3;
const API_CREATE_TOPICS: i16 = 19;

#[derive(Default)]
struct ClusterMetadata {
    brokers: BTreeMap<i32, String>,
    leaders: BTreeMap<(String, u32), i32>,
}

struct BrokerConn {
    stream: TcpStream,
    corr_id: i32,
}

impl BrokerConn {
    async fn connect(addr: &str) -> Result<Self, String> {
        let stream = timeout(IO_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| format!("connect timeout to {addr}"))?
            .map_err(|e| format!("connect {addr}: {e}"))?;
        let _ = stream.set_nodelay(true);
        Ok(Self { stream, corr_id: 0 })
    }

    async fn call(
        &mut self,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<BytesMut, String> {
        self.corr_id = self.corr_id.wrapping_add(1);
        let cid = self.corr_id;
        let header_len = 2 + 2 + 4 + 2 + CLIENT_ID.len();
        let total_len = header_len + body.len();
        let mut frame = BytesMut::with_capacity(4 + total_len);
        frame.put_i32(total_len as i32);
        frame.put_i16(api_key);
        frame.put_i16(api_version);
        frame.put_i32(cid);
        put_string(&mut frame, CLIENT_ID);
        frame.put_slice(body);

        timeout(IO_TIMEOUT, self.stream.write_all(&frame))
            .await
            .map_err(|_| "kafka write timeout".to_string())?
            .map_err(|e| format!("kafka write: {e}"))?;

        let mut len_buf = [0u8; 4];
        timeout(IO_TIMEOUT, self.stream.read_exact(&mut len_buf))
            .await
            .map_err(|_| "kafka read length timeout".to_string())?
            .map_err(|e| format!("kafka read length: {e}"))?;
        let resp_len = i32::from_be_bytes(len_buf);
        if resp_len < 4 {
            return Err(format!("invalid kafka response length {resp_len}"));
        }
        let mut resp = BytesMut::zeroed(resp_len as usize);
        timeout(IO_TIMEOUT, self.stream.read_exact(&mut resp))
            .await
            .map_err(|_| "kafka read body timeout".to_string())?
            .map_err(|e| format!("kafka read body: {e}"))?;
        let resp_cid = resp.get_i32();
        if resp_cid != cid {
            return Err(format!(
                "correlation id mismatch: got {resp_cid}, expected {cid}"
            ));
        }
        Ok(resp)
    }
}

pub struct KafkaDriver {
    bootstrap: Arc<Vec<String>>,
    meta: Arc<RwLock<ClusterMetadata>>,
    conns: Mutex<BTreeMap<i32, BrokerConn>>,
}

impl Clone for KafkaDriver {
    fn clone(&self) -> Self {
        // Each cloned worker gets its own TCP connections so concurrent producers do not serialize.
        Self {
            bootstrap: Arc::clone(&self.bootstrap),
            meta: Arc::clone(&self.meta),
            conns: Mutex::new(BTreeMap::new()),
        }
    }
}

impl KafkaDriver {
    pub fn connect(endpoints: Vec<String>) -> Result<Self, String> {
        if endpoints.is_empty() {
            return Err("kafka requires at least one endpoint".to_string());
        }
        Ok(Self {
            bootstrap: Arc::new(endpoints),
            meta: Arc::new(RwLock::new(ClusterMetadata::default())),
            conns: Mutex::new(BTreeMap::new()),
        })
    }

    async fn refresh_metadata(&self, topic: Option<&str>) -> Result<(), String> {
        let mut body = BytesMut::new();
        match topic {
            Some(name) => {
                body.put_i32(1);
                put_string(&mut body, name);
            }
            None => body.put_i32(0),
        }
        let mut last_err = String::new();
        for addr in self.bootstrap.iter() {
            let mut conn = match BrokerConn::connect(addr).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            match conn.call(API_METADATA, 1, &body).await {
                Ok(mut resp) => {
                    let parsed = parse_metadata_v1(&mut resp)?;
                    let mut guard = self.meta.write().await;
                    if !parsed.brokers.is_empty() {
                        guard.brokers = parsed.brokers;
                    }
                    for (k, v) in parsed.leaders {
                        guard.leaders.insert(k, v);
                    }
                    return Ok(());
                }
                Err(e) => last_err = e,
            }
        }
        Err(format!("kafka metadata failed: {last_err}"))
    }

    async fn leader_broker(&self, topic: &str, partition: u32) -> Result<(i32, String), String> {
        {
            let guard = self.meta.read().await;
            if let Some(&id) = guard.leaders.get(&(topic.to_string(), partition))
                && let Some(addr) = guard.brokers.get(&id)
            {
                return Ok((id, addr.clone()));
            }
        }
        self.refresh_metadata(Some(topic)).await?;
        let guard = self.meta.read().await;
        let id = *guard
            .leaders
            .get(&(topic.to_string(), partition))
            .ok_or_else(|| format!("no leader for {topic}/{partition}"))?;
        let addr = guard
            .brokers
            .get(&id)
            .ok_or_else(|| format!("unknown broker id {id}"))?
            .clone();
        Ok((id, addr))
    }

    async fn call_broker(
        &self,
        broker_id: i32,
        addr: &str,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<BytesMut, String> {
        let mut conns = self.conns.lock().await;
        if let std::collections::btree_map::Entry::Vacant(e) = conns.entry(broker_id) {
            e.insert(BrokerConn::connect(addr).await?);
        }
        let conn = conns.get_mut(&broker_id).expect("inserted above");
        match conn.call(api_key, api_version, body).await {
            Ok(resp) => Ok(resp),
            Err(err) => {
                conns.remove(&broker_id);
                Err(err)
            }
        }
    }
}

impl LogDriver for KafkaDriver {
    async fn create_topic(&self, topic: &str, partitions: u32) -> Result<(), String> {
        self.refresh_metadata(None).await?;
        let (rf, addrs): (i16, Vec<String>) = {
            let guard = self.meta.read().await;
            let rf = guard.brokers.len().clamp(1, 3) as i16;
            let mut addrs: Vec<String> = guard.brokers.values().cloned().collect();
            if addrs.is_empty() {
                addrs = (*self.bootstrap).clone();
            }
            (rf, addrs)
        };
        let mut body = BytesMut::new();
        body.put_i32(1);
        put_string(&mut body, topic);
        body.put_i32(partitions as i32);
        body.put_i16(rf);
        body.put_i32(0);
        body.put_i32(0);
        body.put_i32(30_000);

        let mut last_err = String::new();
        for addr in &addrs {
            let mut conn = match BrokerConn::connect(addr).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            match conn.call(API_CREATE_TOPICS, 0, &body).await {
                Ok(mut resp) => {
                    let count = read_i32(&mut resp)?;
                    if count < 1 {
                        return Err("empty create_topics response".to_string());
                    }
                    let _name = read_string(&mut resp)?;
                    let err_code = read_i16(&mut resp)?;
                    if err_code == 0 || err_code == 36 {
                        for _ in 0..20 {
                            if self.refresh_metadata(Some(topic)).await.is_ok() {
                                let guard = self.meta.read().await;
                                if (0..partitions)
                                    .all(|p| guard.leaders.contains_key(&(topic.to_string(), p)))
                                {
                                    return Ok(());
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        return Ok(());
                    }
                    last_err = format!("create_topics error code {err_code}");
                }
                Err(e) => last_err = e,
            }
        }
        Err(format!("kafka create_topic failed: {last_err}"))
    }

    async fn produce(
        &self,
        topic: &str,
        partition: u32,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<u64, String> {
        let batch = encode_record_batch(&key, &value);
        let mut body = BytesMut::with_capacity(64 + batch.len());
        body.put_i16(-1);
        body.put_i16(-1);
        body.put_i32(30_000);
        body.put_i32(1);
        put_string(&mut body, topic);
        body.put_i32(1);
        body.put_i32(partition as i32);
        body.put_i32(batch.len() as i32);
        body.put_slice(&batch);

        for attempt in 0..4 {
            let (broker_id, addr) = self.leader_broker(topic, partition).await?;
            match self
                .call_broker(broker_id, &addr, API_PRODUCE, 3, &body)
                .await
            {
                Ok(mut resp) => {
                    let topics = read_i32(&mut resp)?;
                    if topics < 1 {
                        return Err("empty produce response".to_string());
                    }
                    let _t = read_string(&mut resp)?;
                    let parts = read_i32(&mut resp)?;
                    if parts < 1 {
                        return Err("empty produce partition response".to_string());
                    }
                    let _p = read_i32(&mut resp)?;
                    let err_code = read_i16(&mut resp)?;
                    let base_offset = read_i64(&mut resp)?;
                    if err_code == 0 {
                        return Ok(base_offset as u64);
                    }
                    if matches!(err_code, 3 | 5 | 6 | 7) && attempt < 3 {
                        let _ = self.refresh_metadata(Some(topic)).await;
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                    return Err(format!("kafka produce error code {err_code}"));
                }
                Err(err) => {
                    if attempt == 3 {
                        return Err(err);
                    }
                    let _ = self.refresh_metadata(Some(topic)).await;
                }
            }
        }
        Err("kafka produce exhausted retries".to_string())
    }

    async fn fetch(
        &self,
        topic: &str,
        partition: u32,
        offset: u64,
        max: u32,
    ) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let mut body = BytesMut::with_capacity(64);
        body.put_i32(-1);
        body.put_i32(50);
        body.put_i32(1);
        body.put_i32(1_048_576);
        body.put_i8(0);
        body.put_i32(1);
        put_string(&mut body, topic);
        body.put_i32(1);
        body.put_i32(partition as i32);
        body.put_i64(offset as i64);
        body.put_i32(1_048_576);

        for attempt in 0..4 {
            let (broker_id, addr) = self.leader_broker(topic, partition).await?;
            match self
                .call_broker(broker_id, &addr, API_FETCH, 4, &body)
                .await
            {
                Ok(mut resp) => {
                    let _throttle = read_i32(&mut resp)?;
                    let topics = read_i32(&mut resp)?;
                    if topics < 1 {
                        return Ok(Vec::new());
                    }
                    let _t = read_string(&mut resp)?;
                    let parts = read_i32(&mut resp)?;
                    if parts < 1 {
                        return Ok(Vec::new());
                    }
                    let _p = read_i32(&mut resp)?;
                    let err_code = read_i16(&mut resp)?;
                    let _hwm = read_i64(&mut resp)?;
                    let _lso = read_i64(&mut resp)?;
                    let aborted_len = read_i32(&mut resp)?;
                    if aborted_len > 0 {
                        for _ in 0..aborted_len {
                            let _pid = read_i64(&mut resp)?;
                            let _first = read_i64(&mut resp)?;
                        }
                    }
                    let rec_len = read_i32(&mut resp)?;
                    if err_code != 0 {
                        if matches!(err_code, 3 | 6) && attempt < 3 {
                            let _ = self.refresh_metadata(Some(topic)).await;
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            continue;
                        }
                        return Err(format!("kafka fetch error code {err_code}"));
                    }
                    if rec_len <= 0 {
                        return Ok(Vec::new());
                    }
                    if resp.remaining() < rec_len as usize {
                        return Err("truncated fetch records".to_string());
                    }
                    let data = resp.split_to(rec_len as usize);
                    return decode_record_batches(&data, offset, max as usize);
                }
                Err(err) => {
                    if attempt == 3 {
                        return Err(err);
                    }
                    let _ = self.refresh_metadata(Some(topic)).await;
                }
            }
        }
        Err("kafka fetch exhausted retries".to_string())
    }
}

fn parse_metadata_v1(buf: &mut BytesMut) -> Result<ClusterMetadata, String> {
    let mut meta = ClusterMetadata::default();
    let broker_count = read_i32(buf)?;
    for _ in 0..broker_count {
        let node_id = read_i32(buf)?;
        let host = read_string(buf)?;
        let port = read_i32(buf)?;
        let _rack = read_nullable_string(buf)?;
        meta.brokers.insert(node_id, format!("{host}:{port}"));
    }
    let _controller_id = read_i32(buf)?;
    let topic_count = read_i32(buf)?;
    for _ in 0..topic_count {
        let err = read_i16(buf)?;
        let name = read_string(buf)?;
        let _internal = read_u8(buf)?;
        let part_count = read_i32(buf)?;
        for _ in 0..part_count {
            let p_err = read_i16(buf)?;
            let p_idx = read_i32(buf)?;
            let leader = read_i32(buf)?;
            let rep_count = read_i32(buf)?;
            for _ in 0..rep_count {
                let _ = read_i32(buf)?;
            }
            let isr_count = read_i32(buf)?;
            for _ in 0..isr_count {
                let _ = read_i32(buf)?;
            }
            if err == 0 && p_err == 0 && leader >= 0 {
                meta.leaders.insert((name.clone(), p_idx as u32), leader);
            }
        }
    }
    Ok(meta)
}

pub fn encode_record_batch(key: &[u8], value: &[u8]) -> Vec<u8> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    let mut rec_body = Vec::with_capacity(16 + key.len() + value.len());
    rec_body.push(0);
    put_varint(&mut rec_body, 0);
    put_varint(&mut rec_body, 0);
    put_varint(&mut rec_body, key.len() as i64);
    rec_body.extend_from_slice(key);
    put_varint(&mut rec_body, value.len() as i64);
    rec_body.extend_from_slice(value);
    put_varint(&mut rec_body, 0);

    let mut rec = Vec::with_capacity(5 + rec_body.len());
    put_varint(&mut rec, rec_body.len() as i64);
    rec.extend_from_slice(&rec_body);

    let mut tail = BytesMut::with_capacity(40 + rec.len());
    tail.put_i16(0);
    tail.put_i32(0);
    tail.put_i64(now_ms);
    tail.put_i64(now_ms);
    tail.put_i64(-1);
    tail.put_i16(-1);
    tail.put_i32(-1);
    tail.put_i32(1);
    tail.put_slice(&rec);

    let crc = crc32c::crc32c(&tail);
    let batch_len = 4 + 1 + 4 + tail.len();
    let mut batch = BytesMut::with_capacity(12 + batch_len);
    batch.put_i64(0);
    batch.put_i32(batch_len as i32);
    batch.put_i32(0);
    batch.put_i8(2);
    batch.put_u32(crc);
    batch.put_slice(&tail);
    batch.to_vec()
}

pub fn decode_record_batches(
    data: &[u8],
    min_offset: u64,
    max_records: usize,
) -> Result<Vec<(u64, Vec<u8>)>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 12 <= data.len() && out.len() < max_records {
        let base_offset = i64::from_be_bytes(data[pos..pos + 8].try_into().unwrap());
        let batch_len = i32::from_be_bytes(data[pos + 8..pos + 12].try_into().unwrap());
        if batch_len < 49 {
            break;
        }
        let batch_end = pos + 12 + batch_len as usize;
        if batch_end > data.len() {
            break;
        }
        let magic = data[pos + 16];
        if magic != 2 {
            return Err(format!("unsupported kafka record batch magic {magic}"));
        }
        let attributes = i16::from_be_bytes(data[pos + 21..pos + 23].try_into().unwrap());
        if attributes & 0x07 != 0 {
            return Err("compressed kafka batches are not supported".to_string());
        }
        let count = i32::from_be_bytes(data[pos + 57..pos + 61].try_into().unwrap());
        let mut rpos = pos + 61;
        for _ in 0..count {
            if rpos >= batch_end || out.len() >= max_records {
                break;
            }
            let (rec_len, n) = read_varint(&data[rpos..batch_end])?;
            rpos += n;
            let rec_end = rpos + rec_len as usize;
            if rec_len < 0 || rec_end > batch_end {
                return Err("malformed kafka record length".to_string());
            }
            let mut p = rpos + 1;
            let (_, n) = read_varint(&data[p..rec_end])?;
            p += n;
            let (offset_delta, n) = read_varint(&data[p..rec_end])?;
            p += n;
            let (key_len, n) = read_varint(&data[p..rec_end])?;
            p += n;
            if key_len > 0 {
                p += key_len as usize;
            }
            let (val_len, n) = read_varint(&data[p..rec_end])?;
            p += n;
            let value = if val_len >= 0 {
                let end = p + val_len as usize;
                if end > rec_end {
                    return Err("truncated kafka record value".to_string());
                }
                data[p..end].to_vec()
            } else {
                Vec::new()
            };
            let offset = (base_offset + offset_delta) as u64;
            if offset >= min_offset {
                out.push((offset, value));
            }
            rpos = rec_end;
        }
        pos = batch_end;
    }
    Ok(out)
}

pub fn put_string(buf: &mut BytesMut, s: &str) {
    buf.put_i16(s.len() as i16);
    buf.put_slice(s.as_bytes());
}

pub fn put_varint(buf: &mut Vec<u8>, value: i64) {
    let mut u = ((value << 1) ^ (value >> 63)) as u64;
    while u >= 0x80 {
        buf.push((u as u8 & 0x7f) | 0x80);
        u >>= 7;
    }
    buf.push(u as u8);
}

pub fn read_varint(slice: &[u8]) -> Result<(i64, usize), String> {
    let mut u = 0u64;
    let mut shift = 0u32;
    for (idx, &byte) in slice.iter().enumerate() {
        u |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            let signed = ((u >> 1) as i64) ^ -((u & 1) as i64);
            return Ok((signed, idx + 1));
        }
        shift += 7;
        if shift >= 64 {
            return Err("varint overflow".to_string());
        }
    }
    Err("truncated varint".to_string())
}

fn read_u8(buf: &mut BytesMut) -> Result<u8, String> {
    if buf.remaining() < 1 {
        return Err("truncated u8".to_string());
    }
    Ok(buf.get_u8())
}

fn read_i16(buf: &mut BytesMut) -> Result<i16, String> {
    if buf.remaining() < 2 {
        return Err("truncated i16".to_string());
    }
    Ok(buf.get_i16())
}

fn read_i32(buf: &mut BytesMut) -> Result<i32, String> {
    if buf.remaining() < 4 {
        return Err("truncated i32".to_string());
    }
    Ok(buf.get_i32())
}

fn read_i64(buf: &mut BytesMut) -> Result<i64, String> {
    if buf.remaining() < 8 {
        return Err("truncated i64".to_string());
    }
    Ok(buf.get_i64())
}

fn read_string(buf: &mut BytesMut) -> Result<String, String> {
    let len = read_i16(buf)?;
    if len < 0 || buf.remaining() < len as usize {
        return Err("truncated string".to_string());
    }
    let bytes = buf.split_to(len as usize);
    String::from_utf8(bytes.to_vec()).map_err(|e| format!("invalid utf8: {e}"))
}

fn read_nullable_string(buf: &mut BytesMut) -> Result<Option<String>, String> {
    let len = read_i16(buf)?;
    if len < 0 {
        return Ok(None);
    }
    if buf.remaining() < len as usize {
        return Err("truncated nullable string".to_string());
    }
    let bytes = buf.split_to(len as usize);
    String::from_utf8(bytes.to_vec())
        .map(Some)
        .map_err(|e| format!("invalid utf8: {e}"))
}

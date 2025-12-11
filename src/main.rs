use std::{cmp::min, collections::HashMap, env, fs::OpenOptions, io::Write};

use alloy::sol_types::SolEvent;
use alloy::{
    primitives::{Address, B256, address, keccak256},
    providers::{Provider, ProviderBuilder, WsConnect},
    rpc::types::{BlockId, BlockNumberOrTag, Filter, Log},
    sol,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use dotenvy::dotenv;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::time::{Duration, sleep};
use url::Url;

const CONTRACT_ADDR: Address = address!("0xade09617f2141cb79f5de52018be71d1f511ad58");

sol! {
    event Mint(address indexed to, uint256 amount);
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    // #region agent log
    log_debug(
        "H1",
        "main:entry",
        "main start",
        json!({ "envs": ["RPC_URL","WS_URL","START_BLOCK","END_BLOCK","CHUNK_SIZE"] }),
    );
    // #endregion

    let rpc_url = env::var("RPC_URL")
        .context("请设置环境变量 RPC_URL，例如 https://sepolia.infura.io/v3/<key>")?;
    let ws_url = env::var("WS_URL").ok();

    let rpc_url = Url::parse(&rpc_url).context("解析 RPC_URL 失败")?;
    let http = ProviderBuilder::new().connect_http(rpc_url);

    let start_block = env::var("START_BLOCK")
        .ok()
        .and_then(|v| v.parse::<u64>().ok());
    let end_block_env = env::var("END_BLOCK")
        .ok()
        .and_then(|v| v.parse::<u64>().ok());
    let chunk_size = env::var("CHUNK_SIZE")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(20);

    let latest_block: u64 = http
        .get_block_number()
        .await
        .context("获取最新区块失败")?
        .try_into()
        .unwrap_or_default();
    rpc_pause().await;
    let from_block = start_block.unwrap_or(0);
    let to_block = end_block_env.unwrap_or(latest_block);
    if from_block > to_block {
        anyhow::bail!("START_BLOCK 大于 END_BLOCK/最新区块，区间为空");
    }

    let mut events = Vec::new();
    let mut block_ts: HashMap<u64, DateTime<Utc>> = HashMap::new();

    // #region agent log
    log_debug(
        "H2",
        "main:range_init",
        "computed range",
        json!({ "from_block": from_block, "to_block": to_block, "chunk_size": chunk_size }),
    );
    // #endregion

    println!(
        "拉取历史 Mint 事件: from {} to {}，分段大小 {}",
        from_block, to_block, chunk_size
    );
    let mut current = from_block;
    while current <= to_block {
        let end = min(current.saturating_add(chunk_size - 1), to_block);
        fetch_range(&http, current, end, &mut block_ts, &mut events).await?;
        current = end.saturating_add(1);
    }

    if events.is_empty() {
        println!("历史区间没有找到 Mint 事件");
    } else {
        events.sort_by_key(|(block, idx, ..)| (*block, *idx));
        for (block, idx, ts, ev) in &events {
            println!(
                "[block #{}, log {} @ {}] Mint to {} amount {}",
                block, idx, ts, ev.to, ev.amount
            );
        }
        println!("历史事件总数: {}", events.len());
    }

    let next_from = to_block.saturating_add(1);

    if let Some(ws) = ws_url {
        println!("开始实时监听 (WS): 从区块 {} 起订阅新事件", next_from);
        listen_realtime(ws, next_from, &http, &mut block_ts).await?;
    } else {
        println!("未设置 WS_URL，实时监听未启用。设置 WS_URL 可订阅新增事件。");
    }

    Ok(())
}

fn mint_topic() -> B256 {
    B256::from(keccak256("Mint(address,uint256)"))
}

async fn fetch_range<P: Provider>(
    provider: &P,
    from: u64,
    to: u64,
    block_ts: &mut HashMap<u64, DateTime<Utc>>,
    events: &mut Vec<(u64, u64, DateTime<Utc>, Mint)>,
) -> Result<()> {
    // #region agent log
    log_debug(
        "H3",
        "fetch_range:entry",
        "fetch_range start",
        json!({ "from": from, "to": to }),
    );
    // #endregion

    let filter = Filter::new()
        .address(CONTRACT_ADDR)
        .event_signature(mint_topic())
        .from_block(BlockNumberOrTag::Number(from.into()))
        .to_block(BlockNumberOrTag::Number(to.into()));

    let logs: Vec<Log> = provider
        .get_logs(&filter)
        .await
        .with_context(|| format!("拉取区间 {}-{} 的 Mint 事件失败", from, to))?;
    rpc_pause().await;

    for log in logs {
        let block_num: u64 = log
            .block_number
            .context("日志缺少区块号")?
            .try_into()
            .unwrap_or_default();
        let log_index: u64 = log
            .log_index
            .unwrap_or_default()
            .try_into()
            .unwrap_or_default();

        let ts = match block_ts.get(&block_num) {
            Some(ts) => *ts,
            None => {
                let block = provider
                    .get_block(BlockId::Number(block_num.into()))
                    .await?
                    .context("区块不存在")?;
                rpc_pause().await;
                let secs: u64 = block.header.inner.timestamp.try_into().unwrap_or_default();
                let dt = DateTime::<Utc>::from_timestamp(secs as i64, 0)
                    .unwrap_or_else(|| DateTime::<Utc>::UNIX_EPOCH);
                block_ts.insert(block_num, dt);
                dt
            }
        };

        let parsed = Mint::decode_raw_log(log.topics(), log.data().data.as_ref())
            .context("解析 Mint 事件失败")?;

        events.push((block_num, log_index, ts, parsed));
    }

    println!("完成区间 {}-{}，累计事件 {}", from, to, events.len());

    Ok(())
}

async fn listen_realtime<P: Provider>(
    ws_url: String,
    from_block: u64,
    http_fallback: &P,
    block_ts: &mut HashMap<u64, DateTime<Utc>>,
) -> Result<()> {
    let ws = ProviderBuilder::new()
        .connect_ws(WsConnect::new(ws_url))
        .await
        .context("连接 WebSocket Provider 失败")?;

    let filter = Filter::new()
        .address(CONTRACT_ADDR)
        .event_signature(mint_topic())
        .from_block(BlockNumberOrTag::Number(from_block.into()));

    let sub = ws.subscribe_logs(&filter).await.context("订阅日志失败")?;
    rpc_pause().await;
    let mut sub = sub.into_stream();

    println!("实时监听中，按 Ctrl+C 退出");

    // #region agent log
    log_debug(
        "H4",
        "listen_realtime:start",
        "realtime subscribed",
        json!({ "from_block": from_block }),
    );
    // #endregion

    while let Some(log) = sub.next().await {
        let log = log;
        let block_num: u64 = log
            .block_number
            .unwrap_or_else(|| from_block.into())
            .try_into()
            .unwrap_or_default();
        let log_index: u64 = log
            .log_index
            .unwrap_or_default()
            .try_into()
            .unwrap_or_default();

        let ts = match block_ts.get(&block_num) {
            Some(ts) => *ts,
            None => {
                let block = http_fallback
                    .get_block(BlockId::Number(block_num.into()))
                    .await?
                    .context("区块不存在")?;
                rpc_pause().await;
                let secs: u64 = block.header.inner.timestamp.try_into().unwrap_or_default();
                let dt = DateTime::<Utc>::from_timestamp(secs as i64, 0)
                    .unwrap_or_else(|| DateTime::<Utc>::UNIX_EPOCH);
                block_ts.insert(block_num, dt);
                dt
            }
        };

        let parsed = Mint::decode_raw_log(log.topics(), log.data().data.as_ref())
            .context("解析 Mint 事件失败")?;

        println!(
            "[new][block #{}, log {} @ {}] Mint to {} amount {}",
            block_num, log_index, ts, parsed.to, parsed.amount
        );
    }

    Ok(())
}

fn log_debug(hypothesis_id: &str, location: &str, message: &str, data: Value) {
    let payload = json!({
        "sessionId": "debug-session",
        "runId": "pre-fix",
        "hypothesisId": hypothesis_id,
        "location": location,
        "message": message,
        "data": data,
        "timestamp": chrono::Utc::now().timestamp_millis()
    });
    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .append(true)
        .open("/home/ubuntu/.cursor/debug.log")
    {
        let _ = writeln!(f, "{}", payload);
    }
}

async fn rpc_pause() {
    sleep(Duration::from_millis(300)).await;
}

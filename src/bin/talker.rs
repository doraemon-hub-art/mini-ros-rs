// src/bin/talker.rs
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[tokio::main]
async fn main() {
    println!("=== [MiniROS Talker] 传感器节点已启动 ===");

    let mut count = 0;
    loop {
        // 模拟温度传感器数据
        let temperature = 20.0 + (count as f32) * 0.2;
        
        // 建立连接并发送发布暗号，格式为: "PUB:temp:20.2C"
        match TcpStream::connect("127.0.0.1:11311").await {
            Ok(mut socket) => {
                let payload = format!("{:.1} C", temperature);
                let pub_cmd = format!("PUB:temp:{}", payload);

                // 发送数据
                socket.write_all(pub_cmd.as_bytes()).await.unwrap();
                println!("[Talker] 已发布话题 [temp] 数据: {}", payload);
            }
            Err(e) => {
                println!("[Talker] 无法连接到 Master: {}", e);
            }
        }

        count += 1;
        // 每隔 1 秒发布一次
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
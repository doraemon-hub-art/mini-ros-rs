// src/bin/listener.rs
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() {
    println!("=== [MiniROS Listener] 正在连接 Master... ===");

    // 连接到 Master 注册中心
    match TcpStream::connect("127.0.0.1:11311").await {
        Ok(mut socket) => {
            println!("[Listener] 连接 Master 成功！");

            // 1. 发送订阅暗号：我要订阅 "temp" 这个话题
            let sub_cmd = "SUB:temp";
            socket.write_all(sub_cmd.as_bytes()).await.unwrap();
            println!("[Listener] 已成功订阅话题 'temp'，正在等待数据流入...\n");

            // 2. 循环读取来自 Master 转发的数据
            let mut buffer = [0; 512];
            loop {
                match socket.read(&mut buffer).await {
                    Ok(0) => {
                        println!("[Listener] Master 断开了连接。");
                        break;
                    }
                    Ok(n) => {
                        let raw_msg = String::from_utf8_lossy(&buffer[..n]);
                        // 打印收到的转发数据
                        println!("[Listener] 收到数据: {}", raw_msg.trim());
                    }
                    Err(e) => {
                        println!("[Listener] 读取错误: {}", e);
                        break;
                    }
                }
            }
        }
        Err(e) => {
            println!("[Listener] 无法连接到 Master: {}", e);
        }
    }
}
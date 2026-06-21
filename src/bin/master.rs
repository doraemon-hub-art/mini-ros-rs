// src/bin/master.rs

//! # Mini-ROS-RS Master 注册中心与消息中转站
//!
//! 本模块实现 Mini-ROS-RS 的中心节点（Master）。
//! Master 负责监听 Node 的连接，管理话题订阅关系，
//! 并将发布者（Publisher）发送的消息转发给所有订阅者（Subscriber）。
//!
//! ## 核心功能
//! - 异步 TCP 服务器：使用 Tokio 处理并发连接。
//! - 消息路由：根据订阅关系将消息从发布者转发给订阅者。
//! - 协议解析：使用 `mini_ros_rs::Message` 枚举解析通信协议。
//!
//! ## 历史记录
//! - **作者**: YourName <your_email@example.com>
//! - **创建日期**: 2026-xx-xx

use mini_ros_rs::{parse_message, Message}; // 从 lib.rs 导入我们的协议解析函数和 Message 枚举
use tokio::net::{TcpListener, TcpStream}; // 异步 TCP 监听和流
use tokio::sync::broadcast; // 异步广播通道，用于消息转发
use tokio::io::{AsyncReadExt, AsyncWriteExt}; // 异步读写 trait
use std::collections::{HashMap, HashSet}; // 用于管理订阅关系和客户端连接
use std::sync::{Arc, Mutex}; // 多线程共享状态（原子引用计数 + 互斥锁）
use std::error::Error; // 错误处理

/// Master 的核心状态，需要在多个异步任务中共享
/// 使用 Arc<Mutex<...>> 模式在 Rust 中实现多任务共享可变状态。
struct MasterState {
    /// 存储每个话题的订阅者。
    /// HashMap<TopicName, HashSet<ClientIdentifier>>
    /// 这里用 Socket 地址作为 ClientIdentifier
    subscriptions: HashMap<String, HashSet<String>>,

    /// 广播通道发送端，用于 Master 向所有连接的客户端发送消息。
    /// 这是一个特殊的通道，可以支持多个消费者（订阅者）。
    #[allow(dead_code)] // 暂时不用，但结构先放着
    broadcast_tx: broadcast::Sender<String>,
}

#[tokio::main] // 将 main 函数标记为 Tokio 异步运行时入口
async fn main() -> Result<(), Box<dyn Error>> { // 返回 Result 用于错误传播
    let addr = "127.0.0.1:11311";
    let listener = TcpListener::bind(addr).await?; // 异步绑定 TCP 监听器
    println!("=== [MiniROS Master] 已启动，正在监听端口 {}... ===", addr);

    // 创建广播通道，容量为 16
    let (broadcast_tx, _broadcast_rx) = broadcast::channel(16);

    // 初始化 Master 状态，用 Arc<Mutex> 包裹，以便在多个任务中安全共享
    let state = Arc::new(Mutex::new(MasterState {
        subscriptions: HashMap::new(),
        broadcast_tx: broadcast_tx.clone(), // MasterState 内部也持有发送端
    }));

    // 循环接受新的客户端连接
    loop {
        let (socket, client_addr) = listener.accept().await?; // 接受一个新连接
        println!("[Master] 新 Node 连接成功：{}", client_addr);

        // 为每个新连接创建一个独立的异步任务（Tokio task / Goroutine）
        let state_clone = Arc::clone(&state); // 克隆 Arc 引用计数
        let broadcast_tx_clone = broadcast_tx.clone(); // 克隆广播通道发送端

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, client_addr.to_string(), state_clone, broadcast_tx_clone).await {
                eprintln!("[Master] 处理客户端 {} 错误: {}", client_addr, e);
            }
            println!("[Master] 客户端 {} 连接已断开。", client_addr);
        });
    }
}

/// 处理单个客户端连接的异步函数
async fn handle_client(
    mut socket: TcpStream,
    client_id: String,
    state: Arc<Mutex<MasterState>>,
    broadcast_tx: broadcast::Sender<String>,
) -> Result<(), Box<dyn Error>> {
    let mut rx = broadcast_tx.subscribe(); // 为当前客户端创建一个广播接收端

    // 缓冲区，用于读取客户端数据
    let mut buf = [0; 1024];

    // 主循环：同时处理两个异步事件：
    // 1. 从客户端 socket 读取数据 (客户端发送的 PUB/SUB 命令)
    // 2. 从广播通道接收 Master 发来的消息 (其他客户端发布的，需要转发给这个客户端的消息)
    loop {
        tokio::select! {
            // 收到客户端发来的数据
            // `socket.read(&mut buf)` 会阻塞直到有数据
            Ok(n) = socket.read(&mut buf) => {
                if n == 0 { // 客户端关闭连接
                    break;
                }
                let raw_msg = String::from_utf8_lossy(&buf[..n]);
                // println!("[Master][{}] 收到原始消息: {}", client_id, raw_msg.trim());

                // 解析消息并处理
                match parse_message(raw_msg.trim()) {
                    Message::Subscribe(topic) => {
                        println!("[Master][{}] 订阅话题: {}", client_id, topic);
                        let mut s = state.lock().unwrap(); // 获取互斥锁
                        s.subscriptions.entry(topic).or_default().insert(client_id.clone());
                    }
                    Message::Publish(topic, payload) => {
                        println!("[Master][{}] 发布话题: {}, 内容: {}", client_id, topic, payload);
                        let msg_to_broadcast = format!("PUB:{}:{}", topic, payload);

                        // 转发消息给所有订阅了该话题的客户端
                        // 注意：这里是一个简化的广播，实际上应该只转发给订阅者。
                        // 在后续完善时，我们会优化此处逻辑。
                        let _ = broadcast_tx.send(msg_to_broadcast); 
                    }
                    Message::Invalid => {
                        eprintln!("[Master][{}] 收到无效消息: {}", client_id, raw_msg.trim());
                    }
                }
            }
            // 从广播通道收到其他客户端发布的消息
            Ok(msg) = rx.recv() => {
                // TODO: 完善此处的转发逻辑，确保只转发给真正的订阅者
                // 目前是广播，所有连接的客户端都会收到。
                // 应该检查 `state.lock().unwrap().subscriptions` 是否包含当前客户端和当前话题
                println!("[Master] 广播消息 '{}' 给 {}", msg.trim(), client_id);
                socket.write_all(msg.as_bytes()).await?;
            }
            // 任意一个分支报错，或者客户端断开连接，都会退出循环
            else => break,
        }
    }

    // 客户端断开连接后，从所有订阅中移除该客户端
    let mut s = state.lock().unwrap();
    for (_topic, subscribers) in s.subscriptions.iter_mut() {
        subscribers.remove(&client_id);
    }

    Ok(())
}
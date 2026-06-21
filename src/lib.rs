// src/lib.rs

/// 定义我们中间件支持的“暗号”（消息类型）
#[derive(Debug, Clone)]
pub enum Message {
    /// 订阅消息，携带一个参数：话题名（Topic）
    Subscribe(String),
    /// 发布消息，携带两个参数：话题名（Topic）和 消息内容（Payload）
    Publish(String, String),
    /// 无法解析的无效消息
    Invalid,
}

/// 解析函数：将网络上收到的原始文本（例如 "SUB:temp" 或 "PUB:temp:25C"）
/// 解析成上面定义好的 Message 枚举类型
pub fn parse_message(raw_str: &str) -> Message {
    // 使用冒号 ":" 分割字符串，最多分割成 3 部分
    // splitn(3, ':') 的意思是：遇到前两个冒号分割，后面的保留不分割
    let parts: Vec<&str> = raw_str.trim().splitn(3, ':').collect();

    match parts.get(0) {
        // 如果开头是 "SUB"，代表是订阅指令
        Some(&"SUB") => {
            if let Some(topic) = parts.get(1) {
                Message::Subscribe(topic.to_string())
            } else {
                Message::Invalid
            }
        }
        // 如果开头是 "PUB"，代表是发布指令
        Some(&"PUB") => {
            if let (Some(topic), Some(payload)) = (parts.get(1), parts.get(2)) {
                Message::Publish(topic.to_string(), payload.to_string())
            } else {
                Message::Invalid
            }
        }
        // 其他情况一律视为无效消息
        _ => Message::Invalid,
    }
}
//! Redis key names, matching kombu's Redis transport.
use crate::RedisConfig;

/// kombu `unacked_key`: hash of delivery tag -> `json([payload, exchange, routing_key])`.
pub(crate) const UNACKED: &str = "unacked";
/// kombu `unacked_index_key`: zset of delivery tag scored by float epoch seconds.
pub(crate) const UNACKED_INDEX: &str = "unacked_index";

/// kombu `_q_for_pri`: the list key holding `queue`'s messages at priority `pri`.
///
/// `pri` is mapped down to a step as `steps[bisect(steps, pri) - 1]` (so with
/// Python's index -1 a value below the first step maps to the last step). Step 0
/// is the bare queue name; any other step is `"{queue}{sep}{step}"`.
pub(crate) fn queue_for_priority(queue: &str, pri: u8, cfg: &RedisConfig) -> String {
    let steps = &cfg.priority_steps;
    let idx = steps.partition_point(|&s| s <= pri);
    let step = if idx == 0 {
        steps.last().copied().unwrap_or(0)
    } else {
        steps[idx - 1]
    };
    if step == 0 {
        queue.to_string()
    } else {
        format!("{queue}{}{step}", cfg.sep)
    }
}

/// The key list for one `BRPOP`, in kombu `_brpop_start` order: priority-major,
/// `[q_for_pri(q, p) for p in steps for q in queues]`.
pub fn brpop_keys(queues: &[String], cfg: &RedisConfig) -> Vec<String> {
    cfg.priority_steps
        .iter()
        .flat_map(|&p| queues.iter().map(move |q| queue_for_priority(q, p, cfg)))
        .collect()
}

/// kombu `dest.rsplit(sep, 1)[0]`: the queue a popped list key belongs to.
pub(crate) fn queue_of_key<'a>(key: &'a str, cfg: &RedisConfig) -> &'a str {
    key.rsplit_once(cfg.sep.as_str()).map_or(key, |(q, _)| q)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_maps_down_to_step() {
        let c = RedisConfig::default();
        assert_eq!(queue_for_priority("q", 0, &c), "q");
        assert_eq!(queue_for_priority("q", 2, &c), "q");
        assert_eq!(queue_for_priority("q", 3, &c), "q\x06\x163");
        assert_eq!(queue_for_priority("q", 7, &c), "q\x06\x166");
        assert_eq!(queue_for_priority("q", 255, &c), "q\x06\x169");
    }

    #[test]
    fn popped_key_maps_back_to_queue() {
        let c = RedisConfig::default();
        assert_eq!(queue_of_key("celery\x06\x166", &c), "celery");
        assert_eq!(queue_of_key("celery", &c), "celery");
    }
}

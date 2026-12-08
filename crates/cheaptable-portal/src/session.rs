//! In-memory sessions behind an opaque cookie. A portal restart signs
//! everyone out, which is fine for an admin tool.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct Sessions<T> {
    ttl: Duration,
    map: Mutex<HashMap<String, (Instant, T)>>,
}

impl<T: Clone> Sessions<T> {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            map: Mutex::new(HashMap::new()),
        }
    }

    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// A new session; returns its token (244 random bits).
    pub fn create(&self, value: T) -> String {
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let now = Instant::now();
        let mut m = self.map.lock().unwrap();
        m.retain(|_, (exp, _)| *exp > now);
        m.insert(token.clone(), (now + self.ttl, value));
        token
    }

    pub fn get(&self, token: &str) -> Option<T> {
        let m = self.map.lock().unwrap();
        m.get(token)
            .filter(|(exp, _)| *exp > Instant::now())
            .map(|(_, v)| v.clone())
    }

    pub fn remove(&self, token: &str) {
        self.map.lock().unwrap().remove(token);
    }

    /// Ends every session `pred` matches (e.g. those of a revoked key).
    pub fn remove_where(&self, pred: impl Fn(&T) -> bool) {
        self.map.lock().unwrap().retain(|_, (_, v)| !pred(v));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_get_expire() {
        let s = Sessions::new(Duration::from_secs(60));
        let t = s.create(7u32);
        assert_eq!(t.len(), 64);
        assert_eq!(s.get(&t), Some(7));
        assert_eq!(s.get("nope"), None);
        s.remove(&t);
        assert_eq!(s.get(&t), None);

        let short = Sessions::new(Duration::ZERO);
        let t = short.create(1u32);
        assert_eq!(short.get(&t), None);

        let t1 = s.create(1);
        let t2 = s.create(2);
        s.remove_where(|v| *v == 1);
        assert_eq!(s.get(&t1), None);
        assert_eq!(s.get(&t2), Some(2));
    }
}

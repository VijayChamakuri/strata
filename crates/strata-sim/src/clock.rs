use std::cell::Cell;
use std::rc::Rc;

use strata_core::Clock;

#[derive(Debug, Clone, Default)]
pub struct SimClock {
    now: Rc<Cell<u64>>,
}

impl SimClock {
    pub fn advance(&self, ms: u64) {
        self.now.set(self.now.get() + ms);
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        self.now.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moves_only_when_advanced() {
        let clock = SimClock::default();
        let view = clock.clone();
        assert_eq!(view.now_ms(), 0);
        assert_eq!(view.now_ms(), 0);
        clock.advance(25);
        assert_eq!(view.now_ms(), 25);
        assert_eq!(view.now_ms(), 25);
    }
}

use scylla::observability::history::HistoryListener;
use scylla::policies::load_balancing::LoadBalancingPolicy;
use scylla::statement::batch::Batch;
use scylla::statement::prepared::PreparedStatement;
use std::sync::Arc;

pub trait Configurable {
    fn set_history(&mut self, history_listener: Arc<dyn HistoryListener>);
    fn set_load_balancing(&mut self, load_balancing_policy: Option<Arc<dyn LoadBalancingPolicy>>);
}

impl Configurable for Batch {
    fn set_history(&mut self, history_listener: Arc<dyn HistoryListener>) {
        self.set_history_listener(history_listener);
    }

    fn set_load_balancing(&mut self, load_balancing_policy: Option<Arc<dyn LoadBalancingPolicy>>) {
        self.set_load_balancing_policy(load_balancing_policy);
    }
}

impl Configurable for PreparedStatement {
    fn set_history(&mut self, history_listener: Arc<dyn HistoryListener>) {
        self.set_history_listener(history_listener);
    }

    fn set_load_balancing(&mut self, load_balancing_policy: Option<Arc<dyn LoadBalancingPolicy>>) {
        self.set_load_balancing_policy(load_balancing_policy);
    }
}

use std::sync::atomic::{AtomicU64, Ordering};

trait RelaxedAtomicU64 {
    fn load_relaxed(&self) -> u64;
    fn fetch_add_relaxed(&self, value: u64) -> u64;
    fn compare_exchange_weak_relaxed(&self, current: u64, next: u64) -> Result<u64, u64>;
}

impl RelaxedAtomicU64 for AtomicU64 {
    fn load_relaxed(&self) -> u64 {
        self.load(Ordering::Relaxed)
    }

    fn fetch_add_relaxed(&self, value: u64) -> u64 {
        self.fetch_add(value, Ordering::Relaxed)
    }

    fn compare_exchange_weak_relaxed(&self, current: u64, next: u64) -> Result<u64, u64> {
        self.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
    }
}

#[cfg(feature = "loom-tests")]
impl RelaxedAtomicU64 for loom::sync::atomic::AtomicU64 {
    fn load_relaxed(&self) -> u64 {
        self.load(loom::sync::atomic::Ordering::Relaxed)
    }

    fn fetch_add_relaxed(&self, value: u64) -> u64 {
        self.fetch_add(value, loom::sync::atomic::Ordering::Relaxed)
    }

    fn compare_exchange_weak_relaxed(&self, current: u64, next: u64) -> Result<u64, u64> {
        self.compare_exchange_weak(
            current,
            next,
            loom::sync::atomic::Ordering::Relaxed,
            loom::sync::atomic::Ordering::Relaxed,
        )
    }
}

#[repr(align(64))]
pub(crate) struct AlignedAtomicU64(AtomicU64);

impl AlignedAtomicU64 {
    pub(crate) fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }

    pub(crate) fn get(&self) -> u64 {
        // ORDEN: lectura observacional sin relacion happens-before; Relaxed es suficiente.
        self.0.load(Ordering::Relaxed)
    }

    pub(crate) fn inc(&self) {
        // ORDEN: contador independiente sin invariantes cross-thread; Relaxed es suficiente.
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_and_get(&self) -> u64 {
        // ORDEN: reserva atomica de un contador; el valor previo solo ordena este contador.
        increment_and_get(&self.0)
    }

    pub(crate) fn inc_by(&self, value: u64) {
        // ORDEN: contador independiente sin invariantes cross-thread; Relaxed es suficiente.
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    pub(crate) fn try_inc_by_up_to(&self, value: u64, limit: u64) -> bool {
        // ORDEN: esta reserva solo protege el limite numerico del contador. La
        // publicacion y vida de los datos pertenecen al contenedor concurrente.
        let mut current = self.0.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(value) else {
                return false;
            };
            if next > limit {
                return false;
            }
            match self
                .0
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
    }

    pub(crate) fn dec_by_saturating(&self, value: u64) {
        // ORDEN: el contador no protege la vida de los datos; la operacion
        // atomica evita underflow entre eliminaciones concurrentes.
        let mut current = self.0.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(value);
            match self
                .0
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    pub(crate) fn dec_saturating(&self) {
        // ORDEN: decremento monotono del mismo contador; Relaxed es suficiente.
        decrement_saturating(&self.0);
    }

    pub(crate) fn update_max(&self, candidate: u64) {
        // ORDEN: maximo observacional monotono; Relaxed es suficiente.
        update_max_relaxed(&self.0, candidate);
    }
}

fn increment_and_get(atomic: &impl RelaxedAtomicU64) -> u64 {
    atomic.fetch_add_relaxed(1).saturating_add(1)
}

fn decrement_saturating(atomic: &impl RelaxedAtomicU64) {
    let mut current = atomic.load_relaxed();
    while current > 0 {
        match atomic.compare_exchange_weak_relaxed(current, current.saturating_sub(1)) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

fn update_max_relaxed(atomic: &impl RelaxedAtomicU64, candidate: u64) {
    let mut current = atomic.load_relaxed();
    while candidate > current {
        match atomic.compare_exchange_weak_relaxed(current, candidate) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

#[cfg(all(test, feature = "loom-tests"))]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::sync::Arc;

    use loom::sync::atomic::{AtomicU64, Ordering};
    use loom::thread;

    use super::{increment_and_get, update_max_relaxed};

    #[test]
    fn concurrent_counter_and_max_are_monotonic_for_all_interleavings() {
        loom::model(|| {
            let counter = Arc::new(AtomicU64::new(0));
            let maximum = Arc::new(AtomicU64::new(0));
            let mut workers = Vec::new();

            for _ in 0..2 {
                let counter = Arc::clone(&counter);
                let maximum = Arc::clone(&maximum);
                workers.push(thread::spawn(move || {
                    let observed = increment_and_get(counter.as_ref());
                    update_max_relaxed(maximum.as_ref(), observed);
                }));
            }

            for worker in workers {
                assert!(worker.join().is_ok());
            }

            assert_eq!(counter.load(Ordering::Relaxed), 2);
            assert_eq!(maximum.load(Ordering::Relaxed), 2);
        });
    }
}

#[cfg(test)]
mod standard_tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::sync::Arc;
    use std::thread;

    use super::AlignedAtomicU64;

    #[test]
    fn bounded_atomic_reservation_is_exact_under_contention() {
        let counter = Arc::new(AlignedAtomicU64::new(0));
        assert!(counter.try_inc_by_up_to(0, 0));

        let workers = (0..16)
            .map(|worker_index| {
                let counter = Arc::clone(&counter);
                thread::Builder::new()
                    .name(format!("bounded-reservation-{worker_index}"))
                    .spawn(move || counter.try_inc_by_up_to(1, 7))
                    .expect("spawn bounded reservation worker")
            })
            .collect::<Vec<_>>();
        let accepted = workers
            .into_iter()
            .map(|worker| worker.join().expect("bounded reservation worker"))
            .filter(|accepted| *accepted)
            .count();

        assert_eq!(accepted, 7);
        assert_eq!(counter.get(), 7);
        assert!(!counter.try_inc_by_up_to(1, 7));
        assert!(!counter.try_inc_by_up_to(u64::MAX, u64::MAX));
        counter.dec_by_saturating(3);
        assert!(counter.try_inc_by_up_to(3, 7));
        assert_eq!(counter.get(), 7);
    }
}

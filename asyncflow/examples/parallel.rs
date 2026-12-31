use std::future::ready;
use std::num::NonZeroUsize;

use asyncflow::core::KeyByExt;
use asyncflow::core::futures::{StreamExt, executor::block_on, stream};
use asyncflow::state::state::HashMapState;
use asyncflow_core::IntoParallelStream;

fn main() {
    block_on(async move {
        let res = stream::iter(0..100).key_by(|o| o % 10 == 0)
            .parallel(NonZeroUsize::new(4).unwrap(), ThreadSpawner)
            .filter(|o| ready(o % 3 == 0))
            .map(|o| o * 2)
            .collect::<Vec<_>>()
            .await;
        println!("{res:?}");
    })
}

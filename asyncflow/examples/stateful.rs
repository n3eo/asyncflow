use std::future::ready;

use asyncflow::core::KeyByExt;
use asyncflow::core::futures::{StreamExt, executor::block_on, stream};
use asyncflow::state::state::HashMapState;
use asyncflow_state::state::Key;

fn main() {
    block_on(async move {
        let state_key_name: Key<u32> = Key::new("sum");

        let keyed = stream::iter(0..10)
            .key_by(|o| o % 3)
            .map::<HashMapState, _, _>(async |_key, value, state| {
                let new = state
                    .get(state_key_name)
                    .unwrap()
                    .map_or_default(|o| o + value);
                state.put(state_key_name, new);
                new
            })
            .collect::<Vec<_>>()
            .await;
        println!("{keyed:?}");
    })
}

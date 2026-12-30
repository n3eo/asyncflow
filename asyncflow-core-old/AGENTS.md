Anything implementation shall wrap around `flume` channels for keying, setting parallelism, duplicating output or merging.

You are only allowed to use native `StreamExt` functions in tests or functions already fully implemented. If a developer uses a function that does not exists. Flag it to the user and ask what to do. Suggest functions he might have intended to use.
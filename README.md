# SPSC lock-free queue

This is my shot at implementing a Single Producer Single Consumer queue in Zig.
This implementation is meant for transferring data between interrupts and the main thread in an embedded context.
For non-embedded it would be a better idea to put the read and write cursors on separate cache lines to avoid false sharing.

Loosely based on [this talk](https://www.youtube.com/watch?v=K3P_Lmq6pw0).

## License

Code in `root.zig` is my original work, licensed under MIT license.
Tests in `main.zig` are based on [this zig implementation of a SPSC queue](https://codeberg.org/zig-multimedia/spsc-queue), which does not specify a license.

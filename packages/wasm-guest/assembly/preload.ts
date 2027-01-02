// The optional entry point that names the calls to warm before a block's
// reduce. Export it from the processor's file, beside the others, with
// `export * from "./leani/preload";`.

import { Block } from "./abi";
import { input, output } from "./ffi";
import { parameters, processor, writeCalls } from "./index";
import { Reader, Writer } from "./postcard";

/** The calls the processor expects its reduce to run after one block. */
export function leani_preload(ptr: u32, len: u32): u32 {
  const reader = new Reader(input(ptr, len));
  const params = parameters(reader.bytes());
  const calls = new Writer();
  writeCalls(calls, processor().preload(params, Block.read(reader)));
  output(calls.finish());
  return 0;
}

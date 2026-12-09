"""Export the existing pinned T5 model; no model downloads or production Python."""
# Offline recovery from pinned local weights. The shared asset specification
# keeps the exported prompt and revision aligned with the reference runner.
import argparse
import json

import onnx
import torch
from transformers import AutoModelForSeq2SeqLM
from transformers.cache_utils import EncoderDecoderCache
from transformers.modeling_outputs import BaseModelOutput

from tools.model_preparation.t5_assets import (
    MAX_GENERATED_TOKENS, MAX_SOURCE_TOKENS, REVISION, add_asset_arguments, write_prompt,
)


class Encoder(torch.nn.Module):
    """Expose encoder states so every decoder step can reuse the same review encoding."""

    def __init__(self, model):
        super().__init__()
        self.encoder = model.encoder

    def forward(self, ids, mask):
        return self.encoder(input_ids=ids, attention_mask=mask).last_hidden_state


class Decoder(torch.nn.Module):
    """Return greedy token IDs and the cache tensors consumed by the JVM runtime."""

    def __init__(self, model, cached, full=False):
        super().__init__()
        self.model = model
        self.cached = cached
        self.full = full

    def forward(self, ids, mask, hidden, *flat):
        past = EncoderDecoderCache.from_legacy_cache(tuple(tuple(flat[i:i+4])
                 for i in range(0, len(flat), 4))) if self.cached else None
        out = self.model(decoder_input_ids=ids, encoder_outputs=BaseModelOutput(last_hidden_state=hidden),
                         attention_mask=mask, past_key_values=past, use_cache=not self.full)
        token = out.logits[:, -1, :].argmax(dim=-1)
        if self.full:
            return token
        legacy = out.past_key_values.to_legacy_cache()
        return (token, *(t for layer in legacy for t in (layer[:2] if self.cached else layer)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_asset_arguments(parser)
    parser.add_argument("--uncached", action="store_true")
    args = parser.parse_args()
    torch.set_num_threads(2)
    output_dir = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    source = args.model_dir
    model = AutoModelForSeq2SeqLM.from_pretrained(source, local_files_only=True, weights_only=True).eval()
    layers = model.config.num_decoder_layers
    enc_ids = torch.tensor([[8, 45, 7, 9, 4, 2, 1, 0]])
    mask = (enc_ids != 0).long()
    ids = torch.zeros((1, 1), dtype=torch.long)

    def export(name, graph, inputs, input_names, output_names, axes):
        file = output_dir / (name + ".onnx")
        torch.onnx.export(graph.eval(), inputs, str(file), input_names=input_names, output_names=output_names,
                          dynamic_axes=axes, opset_version=17, dynamo=False)
        onnx.checker.check_model(str(file))
        print(f"PASS {name} {file.stat().st_size:,} bytes", flush=True)

    # Export separate graphs for first-token initialization and cached steps.
    # The step updates self-attention cache while cross-attention is reused.
    with torch.inference_mode():
        encoder = Encoder(model)
        hidden = encoder(enc_ids, mask)
        batch = {0: "batch"}
        src = {0: "batch", 1: "source"}
        common = {"ids": batch, "mask": src, "hidden": src, "token": batch}
        if not args.uncached or not (output_dir / "encoder.onnx").is_file():
            export("encoder", encoder, (enc_ids, mask), ["ids", "mask"], ["hidden"],
                   {"ids": src, "mask": src, "hidden": src})
        if args.uncached:
            export("full", Decoder(model, False, True), (torch.tensor([[0, 8]]), mask, hidden),
                   ["ids", "mask", "hidden"], ["token"], {**common, "ids": {0:"batch",1:"decoder"}})
        else:
            first = Decoder(model, False)
            groups = ("k", "v", "cross_k", "cross_v")
            present = [f"p_{i}_{kind}" for i in range(layers) for kind in groups]
            init_axes = {name: {0:"batch",2:"source" if "cross" in name else "present"} for name in present}
            export("initial", first, (ids, mask, hidden), ["ids","mask","hidden"], ["token", *present],
                   {**common, **init_axes})
            # Trace the cached graph with two past tokens; both past and present lengths remain dynamic.
            cache = first(torch.tensor([[0,8]]), mask, hidden)[1:]
            past = [f"c_{i}_{kind}" for i in range(layers) for kind in groups]
            step_out = [name for name in present if "cross" not in name]
            axes = {name:{0:"batch",2:"source" if "cross" in name else "past"} for name in past}
            export("step", Decoder(model, True), (ids, mask, hidden, *cache), ["ids","mask","hidden",*past],
                   ["token",*step_out], {**common, **axes, **{name:{0:"batch",2:"present"} for name in step_out}})
    (output_dir / "metadata.json").write_text(json.dumps(dict(layers=layers, pad=0, start=0, eos=1, max_source=MAX_SOURCE_TOKENS,
        max_generated=MAX_GENERATED_TOKENS, revision=REVISION)) + "\n")
    write_prompt(output_dir)


if __name__ == "__main__":
    main()

# 协议兼容性

[English](../protocol.md)

lite-server 的 HTTP 推理接口面支持 **KServe V2 dataplane** 与 **Triton HTTP
协议**（JSON、原始字节，以及 Triton Binary Tensor Data Extension），并在
`/v1` 下提供紧凑的 **OpenAI 兼容**子集。本文记录请求格式，以及相对参考协议
的刻意偏差，供生态客户端对照。

- [Content-Type 分发](#content-type-分发)
- [原始字节 / Tensor 请求](#原始字节--tensor-请求)
- [Triton 二进制 Tensor 数据扩展](#triton-二进制-tensor-数据扩展)
- [调度参数](#调度参数)
- [序列生命周期](#序列生命周期)
- [openai-compact](#openai-compact)
- [模型统计](#模型统计)
- [运行时日志级别控制](#运行时日志级别控制)
- [仓库索引](#仓库索引)
- [与 KServe V2 / Triton 的已知偏差](#与-kserve-v2--triton-的已知偏差)
- [请求体大小限制](#请求体大小限制)
- [错误码](#错误码)

## Content-Type 分发

| 客户端发送                  | Rust 提取器              | Worker 接收                 |
|-----------------------------|--------------------------|----------------------------|
| 缺少 `Content-Type`         | `RequestBody::Json`      | `ctx.request` = 解析后的 JSON |
| `application/json`          | `RequestBody::Json`      | `ctx.request` = 解析后的 JSON |
| `application/*+json`        | `RequestBody::Json`      | `ctx.request` = 解析后的 JSON |
| `application/octet-stream`  | `RequestBody::Raw`       | `ctx.request` = 原始 `bytes` |
| 任何其他值（或无法识别的值）| `RequestBody::Raw`       | `ctx.request` = 原始 `bytes` |
| 存在 `Content-Encoding`     | **415 Unsupported Media**| —                          |
| `Inference-Header-Content-Length` > 0 | `RequestBody::TritonBinary` | `ctx.request` = 解析后的 JSON head；`ctx.binary_data` = tail 视图 |

JSON 请求是零拷贝的：原始字节按原样逐字节转发给 worker，不经过
`Value` → `to_vec` 往返。

## 原始字节 / Tensor 请求

当 `Content-Type` *不是* `application/json`（或其 `+json` 后缀变体）且没有
`Inference-Header-Content-Length` 时，HTTP 推理端点接受**原始字节**请求——
worker 收到原始 `bytes`。

### 客户端示例

#### JSON（不变）

```python
import requests

resp = requests.post(
    "http://localhost:8000/v2/models/my-model/predict",
    json={"prompt": "hello", "max_tokens": 100},
)
```

#### 原始 Tensor 字节

```python
import numpy as np
import requests

arr = np.random.rand(1, 3, 224, 224).astype(np.float32)
resp = requests.post(
    "http://localhost:8000/v2/models/vision/predict",
    data=arr.tobytes(),
    headers={
        "Content-Type": "application/octet-stream",
        "x-tensor-dtype": arr.dtype.str,      # e.g. "<f4" (little-endian float32)
        "x-tensor-shape": ",".join(map(str, arr.shape)),
    },
)
```

#### 原始编码媒体（WAV/JPEG/H.264）

```python
with open("audio.wav", "rb") as f:
    audio_bytes = f.read()

resp = requests.post(
    "http://localhost:8000/v2/models/asr/predict",
    data=audio_bytes,
    headers={
        "Content-Type": "audio/wav",
        "x-media-format": "wav",
    },
)
```

### Worker `decode_request` 范式

worker 的 `decode_request` 会根据客户端发送的 Content-Type，收到解析后的
JSON 或原始字节。使用 `isinstance` 分支：

```python
import numpy as np
import math

class MyAPI(LitAPI):
    def decode_request(self, request, ctx):
        if isinstance(request, bytes):
            # Raw bytes path: read shape/dtype from headers (set by client).
            h = ctx.meta.headers
            dtype = np.dtype(h["x-tensor-dtype"])
            shape = tuple(int(d) for d in h["x-tensor-shape"].split(","))
            expected = math.prod(shape) * dtype.itemsize
            if len(request) != expected:
                raise ValueError(
                    f"body {len(request)}B != expected {expected}B for {dtype}{shape}"
                )
            # frombuffer creates a **read-only view** — call .copy() if you
            # need a writable array.
            return np.frombuffer(request, dtype=dtype).reshape(shape)

        # JSON path (existing behaviour, unchanged).
        return request["input"]

    def predict(self, x):
        # x is a numpy array from the raw path, or a dict/text/etc. from JSON.
        ...

    def encode_response(self, output):
        return output
```

#### 要点

- `np.frombuffer` 会重新解释字节——**长度必须能被** `dtype.itemsize` 整除，
  否则会抛出 `ValueError`。用上面的尺寸检查做守卫。
- **字节序不匹配会造成静默的数据损坏**——始终通过 header 传入 dtype
  （例如 `x-tensor-dtype`）。`dtype.str` 会携带 `"<"`/`">"` 前缀。
- **编码媒体（WAV/MP3/JPEG/H.264）**必须用编解码器（ffmpeg、PIL 等）解码，
  不能用 `frombuffer`。原始字节路径用于*未编码*的 tensor 数据；用
  `x-media-format` header（或类似字段）标示编解码器。
- **形状固定的模型**可以跳过 header 解析，改用 `setup()` 中的
  `self.input_shape`——但 dtype 的字节序仍应来自 header，而不是硬编码。

### Ensemble 模型

Ensemble 模型接受原始字节根输入：字节原样流向第一层，请求的 Content-Type
转发给该步骤的 worker。典型链路——输入图像字节，第一步返回 JSON 特征，后续
步骤保持 JSON——可以端到端工作。

二进制流被刻意限制在 DAG 的两个外侧边界：

| 引用 | 作用于二进制数据 | 结果 |
|---|---|---|
| `$request`（整体） | 根二进制输入 | 透传给步骤 |
| `$request.field` | — | **400**（字节没有字段语义） |
| `$stepN`（整体或字段） | 二进制步骤输出 | **400**（二进制不得在步骤间流动） |

消费该二进制输入的步骤必须把它声明为*唯一*输入——混合 JSON+binary 的输入集
会以 400 拒绝。最后一步自身可以返回二进制（worker 响应上带非 JSON 的
`media_type`）：HTTP 响应随即携带这些字节以及 worker 声明的 Content-Type
原文，与 unary 透传完全一致。在 gRPC 上，字节通过 `InferResponse.data` 返回
（proto 不携带 content type；客户端知晓模型契约）。

## Triton 二进制 Tensor 数据扩展

多 tensor 二进制传输，兼容 KServe V2 dataplane（Triton HTTP 协议）。请求体
是 **JSON head + 拼接的二进制 tail**，由 `Inference-Header-Content-Length`
header 切分：

```http
POST /v2/models/:m/infer
Content-Type: application/octet-stream
Inference-Header-Content-Length: 546      ← JSON head byte count

{"id": "req-1", "inputs": [{"name": "a", "shape": [2], "datatype": "FP32",
  "parameters": {"binary_data_size": 8}}, ...]}   ← 0..N bytes
<binary block for input a: 8 bytes>                  ← N..N+Σ bytes
```

规则（镜像 Triton / KServe）：

- 每个 input 通过 `parameters.binary_data_size` 声明自己的块大小（该 tensor
  的总字节数，小端、行主序）。tail 按**声明顺序**切分。
- **混合输入是合法的**：带 JSON `data` 数组的 input 与带 `binary_data_size`
  的 input 可以共存；Σ 只统计二进制 input。
- Σ `binary_data_size` 必须等于 tail 长度——不匹配返回 **400**。
- 重复的 input 名、负数/非整数尺寸、尺寸溢出、header 超过 body 长度，或
  畸形的 JSON head 都返回 **400**。
- `Inference-Header-Content-Length: 0` 回退到普通 `Content-Type` 分发
  （原始字节，行为不变）。
- Ensemble 模型以 **400** 拒绝 Triton Binary 请求（JSON-head + binary-tail
  容器需要先有命名槽容器）。
- FP16 / BF16 在 dataplane 中没有 JSON 表示——二进制是它们唯一的通道
  （`datatype: "FP16"` + `binary_data_size`）。
- 批请求不解析该 header（批条目共享第一个条目的元数据；线上没有逐条目
  header）。

### Worker 范式

```python
import numpy as np

class MyModel(LitAPI):
    def decode_request(self, request, ctx):
        # ctx.request = parsed JSON head dict (the envelope, unmodified)
        # ctx.binary_data = {input name: memoryview} — declaration order
        # memoryview is a zero-copy view; np.frombuffer accepts it directly.
        a = np.frombuffer(ctx.binary_data["a"], dtype=np.float32)  # view, no copy
        return {"a": a, "head": ctx.request}

    def predict(self, x):
        return x["a"].sum()

    def encode_response(self, output):
        return {"sum": float(output)}
```

对 BYTES datatype 的 tensor，每个元素是 4 字节小端长度前缀，后跟内容
（前缀属于 *tensor 语义*——服务器只按声明的大小切分；解析是 worker 的职责）：

```python
def parse_bytes_tensor(mv):
    out = []
    while mv:
        (n,) = struct.unpack("<I", mv[:4])
        out.append(bytes(mv[4 : 4 + n]))
        mv = mv[4 + n :]
    return out
```

当请求不是 Triton Binary 时，`ctx.binary_data` 为 `None`，`ctx.request`
保持既有的 JSON / 原始字节行为不变。

### tritonclient 端到端

`binary_data_output` 协商 + 响应重组（请求标志 → 二进制响应 → 客户端的
`as_numpy` 值匹配）：

```python
import tritonclient.http as httpclient

client = httpclient.InferenceServerClient(url="localhost:8000")
inp = httpclient.InferInput("input0", [2, 2], "FP32")
inp.set_data_from_numpy(arr)  # binary channel automatically (JSON head + tail)
out = httpclient.InferRequestedOutput("output0", binary_data=True)
resp = client.infer("my-model", [inp], outputs=[out])
result = resp.as_numpy("output0")  # reassembled ndarray, values match
```

Worker 使用 `lite_server.kserve` helper 构建信封输出：

```python
from lite_server.kserve import build_response

def encode_response(self, output, ctx):
    return build_response({"output0": output}, request_id=ctx.meta.request_id)
```

## 调度参数

Unary `/v2/models/{name}/infer`（以及 `/generate` 别名）遵循 Triton 客户端
放在请求顶层 `parameters` 对象中的调度控制——无论是普通 JSON 信封，还是
Triton Binary 请求的 JSON head：

| `parameters` 字段 | 类型 | 映射到 | 语义 |
|---|---|---|---|
| `timeout` | int64，**微秒** | `x-lite-timeout`（相对秒数，float） | 按请求的 deadline 预算：`1` = 1µs = `0.000001` s。必须为正；零/负值被忽略。 |
| `priority` | int64，非负 | `x-lite-priority`（内部队列优先级） | 见下方的映射。 |
| `sequence_id` | string 或 uint64 | `x-sequence-id` | 跨请求的 worker 亲和性。空字符串和 `0` 表示缺失；uint64 渲染为其十进制字符串。 |
| `sequence_start` | boolean | 信封 meta（无 header） | 序列生命周期标记：`true` 为 `sequence_id` 打开一个序列。严格 JSON boolean；其他类型独立于 `sequence_end` 被忽略。 |
| `sequence_end` | boolean | 信封 meta（无 header） | 序列生命周期标记：`true` 为 `sequence_id` 关闭序列。严格 JSON boolean；其他类型独立于 `sequence_start` 被忽略。 |

规则：

- **显式 header 始终优先。** 只有当对应 header 缺失时才会映射参数——header
  是运维方控制、代理可见的通道，权威性高于请求体。
- **尽力而为，绝不拒绝。** JSON 类型错误、越界或无法表示为 header 值的字段
  会被忽略（该提示缺席）；请求本身照常处理。对
  `sequence_start`/`sequence_end` 而言这一点尤其重要：非 boolean 会按字段
  逐个丢弃，因此 `"sequence_start": "yes"` 搭配 boolean `sequence_end` 时，
  end 仍会单独生效。
- **入口作用域。** 这些参数只在 unary 路径读取，与等价 header 的读取位置完全
  相同（deadline 解析、请求提示、worker wire 元数据），因此 body 参数与
  header 在下游行为一致。流式端点与 gRPC 不增加生命周期标志；被动态批处理的
  序列请求仍会在下游按条目携带其标记（见
  [序列生命周期](#序列生命周期)）。
- `/v2` 服务器元数据的 `extensions` 列表声明了 `parameters`。
  `schedule_policy` 与 `sequence` **不**声明：队列策略不可由客户端配置，且
  生命周期标记并不能换来 Triton 的按序列有序调度器或同 worker 保证——见
  [序列生命周期](#序列生命周期)。

**优先级映射（安全偏差）。** Triton 以*更小 = 更紧急*排序优先级，并支持多个
级别；内部队列按*更大优先*分发，并把客户端提供的值钳制到 ≤ 0，因此未认证
客户端只能降低自身优先级，绝不能抢占默认流量。该映射把 Triton 最高的两个
级别折叠到默认级别，其余向下饱和：

| Triton `priority` | 内部优先级 | 效果 |
|---|---|---|
| 0 或 1 | 0（默认） | 与默认流量一起普通 FIFO |
| 2 | −1 | 排在默认流量之后 |
| 3 | −2 | 排在优先级 2 之后 |
| … | `-(priority - 1)`，在 `i32::MIN` 处饱和 | 严格排更小值之后 |

不宣称完整的 Triton 优先级级别语义——上表即为契约。

## 序列生命周期

Unary `/v2` 推理（以及 `/generate` 别名）接受 KServe `parameters` 对象中的
Triton `sequence_start` / `sequence_end` 标记，并在内核中强制执行按序列的
生命周期。作用域被刻意限定得很窄：

- **仅 KServe unary。** 没有生命周期 header；原生与 OpenAI 接口面没有新字段，
  gRPC 不暴露新的公共生命周期字段。流式、bidi、decoupled 与自定义 `@route`
  请求不携带生命周期语义，ensemble DAG 步骤也不感知生命周期。
- **不是 Triton sequence batching。** 内核不运行按序列的有序调度器，也不保证
  同 worker 亲和性：`sequence_id` 粘性路由提示仍是尽力而为，因此同一序列的
  开始、中间与结束可能落到不同 worker。worker 投递可能被重试，因此模型的
  状态转换处理必须按 `sequence_id` 幂等。`/v2` 的 extensions 列表继续声明
  `parameters`，而不是 `sequence`。
- **状态。** 生命周期键为 `(model, version, sequence_id)`；同一 id 在另一个
  模型或版本下是不同的序列。条目存放于进程内存，受
  `server.sequence_ttl_secs` 与 `server.max_sequences` 约束（两者与亲和性
  map 的配置共享，但单独计数）。没有实时驱逐：map 满后，新生命周期序列会在
  清理过期条目后被拒绝，而不是遗忘存活或已关闭的状态。重启会丢弃一切，多实例
  部署也不共享状态——客户端必须把序列在其整个生命周期内固定到一个实例。
- **动态批处理。** 序列请求把标记作为逐条目元数据（`BatchItem.meta`）带入
  批次，因此开始、中间或结束请求在 `predict()` 内的 `ctx.meta` 中仍能看到
  自己的 `sequence_id` / `sequence_start` / `sequence_end`；批上下文中条目
  `uid` 即请求 id。

准入在请求到达队列之前决定；成功的终结 worker 响应提交状态转换，失败、取消或
丢弃则回滚：

| 请求 | 准入 | 结果 |
|---|---|---|
| `sequence_start`/`sequence_end` 为 true 但没有非空 `sequence_id` | **400** `invalid_parameter_value` | — |
| 在未知 id 上 start | 准入 | 成功提交为 **Open**；失败、取消或丢弃回滚为已遗忘 |
| 在未知 id 上 start+end | 准入 | 合法的单请求序列：成功直接提交为 **Closed**；失败回滚为已遗忘 |
| 在 Open id 上的普通请求（无标志） | 准入 | 刷新条目的 TTL |
| 在 Open id 上 end | 准入 | 成功提交为 **Closed**；失败回滚为 **Open**，以便重试 end |
| 在已 Open 的 id 上 start | **409** `conflict` | — |
| 在未知 id 上 end | **409** `conflict` | — |
| 该 id 的 start/end 在途时的任何请求 | **409** `conflict` | — |
| 对存活的 Closed id 的任何 unary 请求 | **409** `conflict` | 该 id 在其 TTL 到期前保持预留 |
| 生命周期 map 已满 | **503** `queue_full` | 与推理队列已满相同路径 |

**Ensemble** 会在 DAG 运行前以 **400** 拒绝信封中携带 true
`sequence_start`/`sequence_end` 的请求；false、缺失或仅携带
`sequence_id` 的请求保持既有 ensemble 行为不变。

## openai-compact

OpenAI API 兼容的紧凑子集，共 5 个端点（根路径 `/v1`）：

| 端点 | 说明 |
|---|---|
| `POST /v1/chat/completions` | Chat completion（unary JSON 或 `stream: true` SSE） |
| `POST /v1/completions` | 文本补全（薄转发给 worker） |
| `POST /v1/embeddings` | Embeddings（薄转发给 worker） |
| `GET /v1/models` | 已注册的模型名 |
| `GET /v1/models/{model}` | 单个模型对象；不存在 → 404（OpenAI 形状） |

**翻译层位于 worker 侧**：服务器对 /v1 做薄转发——请求体只解析
`model`/`stream` 字段（路由 + 解复用）以及 SSE 帧编码（`data: {json}` +
`data: [DONE]`）；chat 请求解析 / completion·chunk·embeddings 构造位于
worker 侧 helper [`lite_server/helpers/openai.py`](../../python/lite_server/helpers/openai.py)
（chat→tensor 属于模型语义；服务器无法通用地翻译）。`/v1/rerank` 未实现
（不是 OpenAI API——见[已知偏差](#与-kserve-v2--triton-的已知偏差)）。

### Worker 集成范式

```python
from lite_server import LitAPI
from lite_server.helpers.openai import (
    parse_chat_request, build_chat_response, build_chat_chunk,
)


class ChatModel(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return parse_chat_request(request)   # {messages, model, stream, ...}

    def predict(self, x, ctx):               # stream: false → unary JSON
        reply = my_generate(x["messages"])
        return build_chat_response(reply, model=x["model"],
                                   request_id=ctx.meta.request_id)

    async def stream_predict(self, x, ctx):  # stream: true → SSE per chunk
        for token in my_generate_stream(x["messages"]):
            yield build_chat_chunk(token, model=x["model"])
```

- **`stream: true`** → SSE（每个 chunk 一条 `data: {json}` + `data: [DONE]`）；
  HTTP 状态由首个 SSE 响应固定，流中错误以随后的
  `data: {"error": {...}}` 事件到达（OpenAI SSE 约定）。流中错误事件是终止
  事件：其后的流直接结束，不会再发 `[DONE]`，客户端应把该错误事件及其后的
  EOF 视为结束。
- **`stream_options.include_usage`** → 末尾的 usage-only chunk。服务器只在
  backend 上报 token usage 时才发出该 chunk；绝不会伪造零 usage 补齐，因此
  一个流可能在 `[DONE]` 后结束而没有 usage chunk。无论之前是否收到 usage
  chunk，客户端都必须处理 `[DONE]`。
- **`stream: false`** → unary JSON（`chat.completion` 形状）。
- 类型化 chat delta 与 usage 对象会透传未知字段（例如供应商扩展
  `reasoning_content`、`refusal`、`prompt_tokens_details`），因此无论 unary
  还是流式响应，供应商数据都会被保留。
- 错误映射（OpenAI 语义）：400 invalid_request_error（缺少 `model` / 畸形
  body），404 model_not_found（模型不存在），429/503 沿用既有语义。
- 二进制（WS/h2 bidi 自有通道）与 OpenAI SSE 互不干扰。
- `model` 位于 body（而非路径）→ 访问日志把 /v1 归类为推理，以路径作为
  target；没有按模型的访问日志。

## 模型统计

Triton 兼容的按模型推理统计（tritonclient 统计调用所指向的路径）：

| 端点 | 说明 |
|---|---|
| `GET /v2/models/{name}/stats` | 模型**每个已加载版本**的统计 |
| `GET /v2/models/{name}/versions/{v}/stats` | 单个版本的统计 |

未知模型或版本返回标准 **404**（不带版本的形式绝不会用空的 `model_stats`
列表回应未知模型）。响应是 Triton 信封：

```json
{"model_stats": [{
  "name": "my-model", "version": "1",
  "last_inference": 1765267200000,
  "inference_count": 12, "execution_count": 12,
  "inference_stats": {
    "success":       {"count": 10, "ns": 812000000},
    "fail":          {"count": 2,  "ns": 90000000},
    "queue":         {"count": 12, "ns": 45000000},
    "compute_input": {"count": 0,  "ns": 0},
    "compute_infer": {"count": 12, "ns": 700000000},
    "compute_output":{"count": 0,  "ns": 0},
    "cache_hit":     {"count": 0,  "ns": 0},
    "cache_miss":    {"count": 0,  "ns": 0}
  },
  "response_stats": {}, "batch_stats": [], "memory_usage": []
}]}
```

可依赖的语义：

- `success` / `fail` / `queue` / `compute_infer` 是**真实测量**（终结结果
  时长拆分、队列等待、worker 往返）——每个数字读取自哪个精确指标见
  [docs/observability.md](observability.md)。`compute_infer` 按**每次 worker
  尝试**计数：被重试的请求每次尝试贡献一个样本，因此它不是按请求延迟。
- **未观测字段不是测量值。** `compute_input`、`compute_output`、`cache_hit`、
  `cache_miss` 始终为 `{"count": 0, "ns": 0}`，`response_stats` /
  `batch_stats` / `memory_usage` 始终为空——lite-server 不对这些阶段埋点。
  客户端不得把它们读作真实的零成本测量。
- `last_inference` 是最近一次请求结束的 epoch 毫秒时间戳；`0` 表示当前已
  加载版本尚未记录任何已完成请求。
- `stats` 是 `/v2/models/{name}/` 下保留的内置尾部：在同一路径声明的自定义
  `@route` 会被内置路由遮蔽（规则同 `generate` / `generate_stream`，偏差
  ⑧a）。请重命名自定义路由（warmup 示例使用 `/warmup-stats`）。
- 这些端点在访问控制中归类为 **Admin**：没有 `access_control` 配置时，它们
  与其他所有 admin 接口面一样仅限回环。

## 运行时日志级别控制

对 **Rust 内核**日志级别的 Triton 形状运行时控制（`/v2` 服务器元数据中的
`logging` 扩展）：

| 端点 | 说明 |
|---|---|
| `GET /v2/logging` | 完整的当前日志状态 |
| `POST /v2/logging` | 部分更新；响应是合并后的完整状态 |

状态使用 Triton 字段子集：

```json
{"log_file": "", "log_info": true, "log_warning": true,
 "log_error": true, "log_verbose_level": 0, "log_format": "default"}
```

每个级别精确映射到一个字段四元组：

| 级别 | `log_info` | `log_warning` | `log_error` | `log_verbose_level` |
|---|---|---|---|---|
| trace | true | true | true | 2 |
| debug | true | true | true | 1 |
| info | true | true | true | 0 |
| warn | false | true | true | 0 |
| error | false | false | true | 0 |
| off | false | false | false | 0 |

可依赖的语义：

- **部分合并。** POST 可以携带任意字段子集；其余字段继承当前状态。
  `log_verbose_level` ≥ 2 会归一化为 trace/2（响应报告 2）。
- **无法表示的组合返回 400**，绝不近似：严重性缺口（例如
  `log_info: true` 搭配 `log_warning: false`）、关闭了某个严重性却启用 verbose
  日志、负数 verbose 级别、未知字段，或 JSON 类型错误的字段（包括显式
  `null`）。
- **仅启动时生效的字段。** `log_file` 报告配置的 `logging.info_output`（仅
  输出到 stdout 时为空字符串）。任何包含 `log_file` 的网络更新都返回 **501**，
  即使它回显当前值。`log_format` 始终为 `default`；任何其他值返回 **501**。
- **有效的 `RUST_LOG` 会锁定该端点**：GET 与 POST 都返回 **409**，因为环境
  变量是运维方的显式权威。无效的 `RUST_LOG` 会回退到配置级别，此时端点仍可写。
- 当进程的 tracing subscriber 不是由 lite-server 安装时返回 **503**（嵌入方
  自己的 subscriber 拥有该进程）。
- **仅运行时。** 更改立即作用于内核的主过滤器与 info 文件过滤器（error 文件
  保持仅含 error），且永不持久化——重启后回到配置的 `logging.level`。
  worker（Python）日志不受影响。
- 每次成功的 POST 都会向控制面审计轨迹写入一条 `logging_update` 记录（见
  [docs/observability.md](observability.md)）；审计目标在每个过滤器中都固定为
  `info`，因此即使是一次 `off` 更新也无法抹掉自己的记录。
- 该端点归类为 **Admin**（未配置 `access_control` 时 fail-closed 到回环），
  不安全的跨站请求会被与所有 admin 变更相同的 CSRF 防护拒绝。

这**不是**完整的 Triton 日志语义——见偏差 ⑫。

## 仓库索引

`POST /v2/repository/index` 列出磁盘上所有可服务的版本与 `.lma` 产物，并与
注册表生命周期合并。响应保持 lite-server 的包裹形状：

```json
{"models": [
  {"name": "mymodel", "version": "1", "path": "/repo/mymodel/1",
   "has_config": true, "type": "litapi",
   "state": "READY", "reason": ""},
  {"name": "mymodel", "version": null, "path": "/repo/mymodel.lma",
   "has_config": false, "type": "artifact",
   "artifact_source": "/repo/mymodel.lma",
   "state": "UNAVAILABLE", "reason": "not loaded"}
]}
```

`state`/`reason` 词汇：

- `READY`（reason 为 `""`）：该版本的注册表状态 `is_serving()` 为真——
  `Ready` **或** `Impaired`。Impaired 版本仍接收流量（部分 worker 被驱逐，
  其余继续服务）；逐 worker 的健康详情在健康端点上，不在此处。
- `UNAVAILABLE` 搭配 snake_case 生命周期词（`pending`、`loading`、
  `warming_up`、`degraded`、`failed`、`unloading`）：已注册但处于非服务状态
  的版本。
- `UNAVAILABLE` 搭配 reason `not loaded`：磁盘上存在但未注册的版本目录，或
  `.lma` 产物。产物行绝不会继承同名活跃版本的状态——磁盘上存在并不能证明
  某个版本已加载并在服务。

可选请求体是 Triton 的 ready 过滤器：**空 body（或仅含空白）表示不过滤**，
与历来所有调用方完全一致；非空 body 必须是一个严格 JSON 对象，其唯一字段是
可选的 boolean `ready`（`{"ready": true}` 只返回 `READY` 行；`false`/缺失
返回全部）。`null`、裸字符串/数字、类型错误或未知字段，以及畸形 JSON 都返回
**400**。

`/v2` 服务器元数据的 `extensions` 列表**不**声明 `model_repository`——见
偏差 ⑬。

## 与 KServe V2 / Triton 的已知偏差

记录相对 KServe V2 dataplane / Triton HTTP 协议的**刻意偏差**，供生态客户端
对照。

| # | 偏差 | 说明 |
|---|---|---|
| ① | **KServe 二进制响应不携带 Content-Type** | KServe `encode()` 只写入 `Inference-Header-Content-Length` header；我们保留 `application/octet-stream`（Triton 约定）——见 [Triton 二进制 Tensor 数据扩展](#triton-二进制-tensor-数据扩展)。 |
| ② | **未实现 KServe CloudEvents 信封** | 既不支持 structured 也不支持 binary CloudEvents 包装；目标是 Triton 的 JSON-head + binary-tail 通道（tritonclient 端到端）。 |
| ③ | **KServe 模型未就绪 → 503（可选对齐）** | KServe 在推理前检查就绪并返回 503；我们的 ready-gate 语义已经存在，不强求对齐。 |
| ④ | **不带版本的 `/config` 解析活跃版本；没有 `/statistics` 别名** | Triton 模型统计实现在 `GET /v2/models/:m/stats` 与 `GET /v2/models/:m/versions/:v/stats`（见[模型统计](#模型统计)）——这是 Triton 与 tritonclient 使用的唯一路径；`/statistics` 别名是非目标。**带版本**的 `GET /v2/models/:m/versions/:v/config` 存在，但返回仓库的 `config.yaml` 树（外加 `PATCH` 扩展），而不是 Triton 的 `ModelConfig`。不带版本的 `GET /v2/models/:m/config` 已挂载，解析模型的**活跃版本**——即推理路由实际使用的指针——而不是 Triton 数值最高的版本，这是刻意偏差：在 canary/加权路由下，编号最高的版本可能收不到流量，不带版本的读取应当描述实际生效的配置。响应与活跃版本的带版本 GET 逐字节相同（相同的脱敏包裹、相同的 etag）；没有活跃版本的模型返回标准 404。没有不带版本的 PATCH（405）：写入保留在显式的带版本路由上。`config` 是保留的内置尾部——在 `/config` 声明的自定义 `@route` 会被遮蔽，规则同 ⑧a。`/v2` 元数据的 `extensions` 列表不声明 `model_configuration`：该包裹不是 Triton 的 `ModelConfig` schema。 |
| ⑤ | **错误体二态** | KServe 模式请求（存在 `Inference-Header-Content-Length`，或 body 为 KServe 信封）对 4xx/5xx 使用扁平的 `{"error": "<message>"}` 形状；非 KServe 请求保持 OpenAI 风格 `{"error":{type,message,code,param}}`——由 `codec-*` crate 渲染，并经 codec registry 分发。 |
| ⑥ | **裸 load 不触发上传后加载** | `POST /v2/repository/models/:m/load` 是活跃版本的别名（幂等 200）；上传后流程必须先做带版本 load/activate。 |
| ⑦ | **worker 元数据由 worker 声明，而非内省** | `/v2/models/:m`（以及带版本形式）的 `inputs`/`outputs` 来自该版本 worker 在握手时声明的 tensor 元数据——Python `LitAPI.metadata()`、Rust `Backend::metadata()`。注册表按版本缓存该声明（带版本端点用所请求版本的缓存作答），未声明的 worker 保持空列表回退（合法降级；tritonclient 不要求非空）。元数据是描述性的，不是校验契约：内核从不据此拒绝请求。 |
| ⑧ | **自有 SSE 格式 vs `generate_stream`** | `/events` 使用自有格式（`data: chunk-N` + 终止 `data: [DONE]`）；`generate_stream` 是 Triton 兼容通道（每 chunk `data: <full JSON>`，错误在事件内携带，结束时关闭连接——没有 `[DONE]`）。两者共存；`generate_stream` 走 `streaming+sse` 门控族，`/generate`（unary）不受门控。**注意：** HTTP 状态由首个 SSE 响应固定；流中错误在随后的 `data:` 事件中到达，客户端必须逐事件检查。流中错误事件是终止事件：其后的流直接结束，不会再发 `data: [DONE]`，客户端应把该错误事件（及其后的 EOF）视为结束，而不是继续等待 `[DONE]`。 |
| ⑧a | **内置 `generate`/`generate_stream` 遮蔽同名自定义 `@route`** | 这些路径是内置路由；声明名为 `generate` / `generate_stream` 的自定义 `@route` 的模型，在这些路径上不再进入回退分发器。若你依赖过它，请重命名自定义路由。 |
| ⑨ | **未实现 `/v1/rerank`** | 不是 OpenAI API（是 KServe 自己的扩展）；openai-compact 恰好是 5 个端点（chat/completions/embeddings/models/models/{model}）。 |
| ⑩ | **翻译层位于 worker 侧** | 服务器对 /v1 做薄转发（body 只解析 `model`/`stream` 用于路由+解复用，以及 SSE 帧编码）；chat 请求解析 / completion·chunk·embeddings 构造位于 worker 侧 helper `lite_server/helpers/openai.py`（chat→tensor 属于模型语义；服务器无法通用地翻译）。 |
| ⑪ | **请求 `parameters` 的 priority 是有损、仅下调的映射** | Triton 优先级级别折叠到内部仅下调的客户端范围：0/1 合并为默认，2+ 饱和为 `-(priority-1)`；不宣称完整的 Triton 优先级级别语义。仅 unary；显式 `x-lite-priority` header 优先——见[调度参数](#调度参数)。 |
| ⑫ | **`/v2/logging` 只覆盖字段子集，不是完整 Triton 日志语义** | 仅提供 `log_file`（只读）、`log_info`、`log_warning`、`log_error`、`log_verbose_level`、`log_format`（= `default`）；分级过滤器无法表达的组返回 400，`log_file`/`log_format` 写入返回 501，更新仅运行时生效（永不持久化）——见[运行时日志级别控制](#运行时日志级别控制)。 |
| ⑬ | **仓库索引保持包裹形状；无 `model_repository` 扩展** | `POST /v2/repository/index` 以 `{"models":[...]}` 作答，携带 lite-server 的逐行字段（`path`/`has_config`/`type`/`artifact_source` 加上 Triton 风格的 `state`/`reason`），而不是 Triton 的裸 `{name, version, state, reason}` 数组；支持 ready 过滤 body。由于该扩展承诺裸数组形状，`/v2` 元数据的 `extensions` 列表不声明 `model_repository`——见[仓库索引](#仓库索引)。 |

## 请求体大小限制

默认：**64 MiB**。由配置中的 `server.max_request_body_bytes` 控制。超过
限制的 body 返回 **413 Payload Too Large**，并带结构化错误体：

```json
{"error": {"type": "invalid_request_error", "code": "payload_too_large",
 "message": "request body exceeds the 67108864 bytes limit",
 "max_size": 67108864, "actual_size": null}}
```

内存预算：最大 body 大小 × 并发在途请求数。根据实例规格与预期并发调整该限制。

## 错误码

| 状态 | Code                        | 触发条件                                      |
|--------|-----------------------------|----------------------------------------------|
| 400    | `invalid_request_body`      | 无效的 JSON 语法                          |
| 400    | `invalid_request_body`      | Ensemble：对二进制数据做字段访问、二进制步骤输出被下游引用，或混合 JSON+binary 步骤输入 |
| 400    | `invalid_triton_binary_head` | Triton Binary：尺寸之和不匹配 / 重复名称 / 缺少名称 / 无效的 `binary_data_size` / 畸形 head 结构（worker 侧双重检查，Python） |
| 400    | `invalid_json`              | worker 侧解析请求 payload 的 JSON 失败 |
| 400    | `invalid_parameter_value`   | `sequence_start`/`sequence_end` 为 true 但没有非空 `sequence_id` |
| 400    | `invalid_parameter_value`   | Ensemble：ensemble 信封上出现 true 的 `sequence_start`/`sequence_end` |
| 409    | `conflict`                  | 序列生命周期冲突：重复 start、在无打开序列时 end、start/end 在途时的请求，或对存活已关闭 `sequence_id` 的任何 unary 请求 |
| 413    | `payload_too_large`         | body 超过 `max_request_body_bytes`        |
| 413    | `payload_too_large`         | 仓库上传超过 `server.max_upload_bytes`（默认：无限制；上传路由豁免 `max_request_body_bytes`） |
| 415    | `unsupported_media_type`    | 存在 `Content-Encoding` header            |

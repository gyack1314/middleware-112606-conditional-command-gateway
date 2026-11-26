# 条件命令网关的幂等身份与不明执行结算

scope 是独立调用者命名空间。version 按 resource 单调递增。authority 独立提供可核实的条件决定。lease 标识一次执行资格，封闭后原节点无权再提交。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **state**　resource/version/value 的已确认初态或其它调用写入事实。
- **request**　scope/key/resource/expected/body，at 为达到网关的秒点。
- **attempt**　scope/key 交给 worker，lease 标识本次。
- **worker**　lease 对应的 prepared、unknown 或 no_effect；no_effect 必须绑定本次执行。
- **authority**　lease 对应的 committed、failed_precondition 或 fenced，包含 resource/expected；committed 提供 version/value。
- **lookup**　查 scope/key，或按 resource 查当前版本。
- **expire**　尝试缩减 expires_before 前已结清的详细结果；仍可识别该键已用过。
- **restart**　网关重启。

## 示例

- lost-success-and-new-current-version.jsonl
- fence-before-retry-and-racing-update.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

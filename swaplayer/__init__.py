"""多进程计算执行器交换层（swap layer）。

组件：
- protocol:  消息帧、确定性数据生成、key 分区、参考结果
- journal:   worker 端持久化分片日志（旧缓存），先落盘后确认
- reconcile: 确认边界与旧缓存对齐的纯逻辑
- stats:     字节 / 消息 / 重发计数器
- source:    键数据生成进程
- exchange:  交换层进程（路由、ack 边界、未确认缓存、重连对齐、回退控制）
- worker:    下游计算进程（分组聚合）
- driver:    实验编排：真实进程启动、SIGKILL 替换、指标汇总与正确性校验
"""

__version__ = "1.0.0"

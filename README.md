# OKX WebSocket Arbitrage Bot (Sample)

该示例使用 WebSocket 实现行情订阅、私有登录与下单；并新增了开仓状态机（OUT/ARMED/IN）：

- OUT：未持仓，等待 `ENTRY_BASIS_PCT` 触发进入 ARMED
- ARMED：跟踪峰值，满足“峰值回落 `RETRACE_PCT` 且仍高于 entry”才真正开仓
- IN：已持仓

额外保护：
- `DISARM_HYSTERESIS_PCT`：避免阈值附近抖动
- `ARMED_MAX_AGE_SEC`：避免长时间上膛后追单
- `COOLDOWN_SEC`：开仓失败/回滚或平仓后冷却

## 使用方式

1. 安装依赖：
   ```bash
   pip install websockets
   ```
2. 修改 `config.env`。
3. 运行：
   ```bash
   python main.py
   ```

## 状态机离线测试

`simulate_entry_gate` 可在不连 OKX 的情况下验证触发逻辑。

# Binary columns

ClickHouse strings can contain arbitrary bytes. To read a binary column,
pass its result name in `binary_columns`.

```python
payload = await client.fetchval(
    "SELECT unhex('00FF') AS payload",
    binary_columns="payload",
)
print(payload)  # b'\x00\xff'
```

Pass a list such as `["payload", "signature"]` for several columns.
The option applies to every `String` and `FixedString` in the selected columns,
including map keys, array elements and strings inside `Dynamic`. It preserves
null padding in `FixedString`. Without it, invalid UTF-8 raises `ChProtocolError`.

Use `binary_columns` only with the [row methods](reading.md). Omit it
from exports because the client returns the server’s bytes without decoding them.

# j-perm-jmespath

A [j-perm](https://github.com/kuschanow/j-perm) plugin that adds [JMESPath](https://jmespath.org) queries to templates: `${? <query>}`.

## Install

```bash
pip install j-perm-jmespath
```

Requires `j-perm >= 2.0` and `jmespath >= 1.0`.

## Example

```python
from j_perm import EngineBuilder
from j_perm_jmespath import JmesPathPlugin

engine = EngineBuilder().use(JmesPathPlugin()).build()

source = {"users": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}]}

engine.apply('''
/adults = "${?source.users[?age >= `18`].name}"
/count  = "${?length(source.users)}"
''', source=source, dest={})
# → {"adults": ["Ann"], "count": 2}
```

* The query root holds every namespace by name: `source`, `dest`, `args`, `temp`, and host or script namespaces (`secrets`, `cache`, …).
* Built-in extra functions `add(a, b)` and `subtract(a, b)`; pass your own `jmespath.Options` and a different `prefix` to `JmesPathPlugin(...)`.
* Reads go through j-perm pointers, so sandbox `read` rules apply (a query reads whole namespaces), and the `templates` restriction can deny the `?` prefix.

Full documentation: [Plugin-JMESPath](https://github.com/kuschanow/j-perm/wiki/Plugin-JMESPath).

## License

MIT

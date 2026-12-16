"""Handlers sub-package — concrete ActionHandler + ActionMatcher implementations,
grouped by logical system.

template   – ``${…}`` substitution + its matcher + unescape function
special    – special-construct dispatch (``$ref``, ``$eval``, ``$and``, ``$or``, ``$not``)
constructs – built-in special handlers (ref_handler, eval_handler, and_handler, or_handler, not_handler)
container  – recursive descent into lists / dicts
identity   – scalar pass-through (catch-all)
ops        – all 17 built-in operation handlers
function   – function definition, calling, and error raising
"""

from .constructs import (
    ref_handler, eval_handler, make_cast_handler,
    and_handler, or_handler, not_handler, if_handler,
    gt_handler, gte_handler, lt_handler, lte_handler, eq_handler, ne_handler, in_handler,
    exists_handler,
    make_add_handler,
    make_sub_handler,
    make_mul_handler,
    div_handler,
    make_pow_handler,
    mod_handler,
    round_handler,
    make_str_split_handler,
    make_str_join_handler,
    str_slice_handler,
    str_upper_handler, str_lower_handler,
    str_strip_handler, str_lstrip_handler, str_rstrip_handler,
    make_str_replace_handler,
    str_contains_handler,
    str_startswith_handler, str_endswith_handler,
    make_regex_match_handler, make_regex_search_handler, make_regex_findall_handler,
    make_regex_replace_handler, make_regex_groups_handler,
    len_handler, keys_handler, values_handler, items_handler,
    reverse_handler, slice_handler, flatten_handler, type_handler,
    sum_handler, avg_handler, min_handler, max_handler,
    sort_handler, unique_handler,
    abs_handler, floor_handler, ceil_handler,
    make_map_handler, make_filter_handler,
    raw_handler,
)
from .container import ContainerMatcher, RecursiveDescentHandler
from .flow import (
    BreakMatcher, BreakHandler,
    ContinueMatcher, ContinueHandler,
    ExitMatcher, ExitHandler,
)
from .function import (
    DefMatcher, CallMatcher, DefHandler, CallHandler,
    RaiseMatcher, RaiseHandler, JPermError,
    ReturnMatcher, ReturnHandler,
)
from .signals import BreakSignal, ContinueSignal, ReturnSignal, ExitSignal, RawValueSignal
from .identity import IdentityHandler
from .ops import (
    SetHandler, CopyHandler,
    DeleteHandler,
    ForeachHandler, WhileHandler, IfHandler, ExecHandler,
    UpdateHandler, DistinctHandler,
    AssertHandler,
    TryHandler,
    DeserializeHandler, SerializeHandler,
    EncodeHandler, DecodeHandler,
    HashHandler,
)
from .special import SpecialFn, SpecialMatcher, SpecialResolveHandler
from .template import TemplMatcher, TemplSubstHandler, template_unescape

__all__ = [
    # template
    "TemplMatcher",
    "TemplSubstHandler",
    "template_unescape",
    # special
    "SpecialFn",
    "SpecialMatcher",
    "SpecialResolveHandler",
    # constructs
    "ref_handler",
    "eval_handler",
    "make_cast_handler",
    "and_handler",
    "or_handler",
    "not_handler",
    "if_handler",
    "gt_handler",
    "gte_handler",
    "lt_handler",
    "lte_handler",
    "eq_handler",
    "ne_handler",
    "in_handler",
    "exists_handler",
    "make_add_handler",
    "make_sub_handler",
    "make_mul_handler",
    "div_handler",
    "make_pow_handler",
    "mod_handler",
    "round_handler",
    "make_str_split_handler",
    "make_str_join_handler",
    "str_slice_handler",
    "str_upper_handler",
    "str_lower_handler",
    "str_strip_handler",
    "str_lstrip_handler",
    "str_rstrip_handler",
    "make_str_replace_handler",
    "str_contains_handler",
    "str_startswith_handler",
    "str_endswith_handler",
    "make_regex_match_handler",
    "make_regex_search_handler",
    "make_regex_findall_handler",
    "make_regex_replace_handler",
    "make_regex_groups_handler",
    # collection / value
    "len_handler",
    "keys_handler",
    "values_handler",
    "items_handler",
    "reverse_handler",
    "slice_handler",
    "flatten_handler",
    "type_handler",
    "sum_handler",
    "avg_handler",
    "min_handler",
    "max_handler",
    "sort_handler",
    "unique_handler",
    "abs_handler",
    "floor_handler",
    "ceil_handler",
    "make_map_handler",
    "make_filter_handler",
    # container
    "ContainerMatcher",
    "RecursiveDescentHandler",
    # identity
    "IdentityHandler",
    # ops
    "SetHandler",
    "CopyHandler",
    "DeleteHandler",
    "ForeachHandler",
    "WhileHandler",
    "IfHandler",
    "ExecHandler",
    "UpdateHandler",
    "DistinctHandler",
    "AssertHandler",
    "TryHandler",
    "DeserializeHandler",
    "SerializeHandler",
    "EncodeHandler",
    "DecodeHandler",
    "HashHandler",
    # flow control
    "BreakMatcher",
    "BreakHandler",
    "ContinueMatcher",
    "ContinueHandler",
    "ExitMatcher",
    "ExitHandler",
    # function
    "DefMatcher",
    "CallMatcher",
    "DefHandler",
    "CallHandler",
    "RaiseMatcher",
    "RaiseHandler",
    "JPermError",
    "ReturnMatcher",
    "ReturnHandler",
    # signals
    "BreakSignal",
    "ContinueSignal",
    "ReturnSignal",
    "ExitSignal",
    "RawValueSignal",
    # raw construct
    "raw_handler",
]

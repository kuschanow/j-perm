grammar earley
start program

program -> block
program -> EXPR_MODE nls expr nls

block -> seps_opt
block -> seps_opt stmts
# Statements are separated by a newline or ';'.  A statement that ends with a
# '}' block may be followed by the next one directly: `if x { } /a = 1`.
# (Requiring the separator elsewhere keeps `return f(x)` one statement.)
stmts -> stmt seps_opt
stmts -> stmt_head stmt seps_opt
stmt_head -> stmt seps
stmt_head -> bstmt
stmt_head -> stmt_head stmt seps
stmt_head -> stmt_head bstmt
bstmt -> ifst
bstmt -> foreachst
bstmt -> whilest
bstmt -> tryst
bstmt -> defst
bstmt -> execblk
bstmt -> literalst
bstmt -> sandboxst
bstmt -> jsonst
seps_opt ->
seps_opt -> seps_opt sep
seps -> sep
seps -> seps sep
sep -> NEWLINE
sep -> ';'

stmt -> assign
stmt -> copy
stmt -> del
stmt -> assertst
stmt -> ifst
stmt -> foreachst
stmt -> whilest
stmt -> dowhilest
stmt -> tryst
stmt -> defst
stmt -> returnst
stmt -> raisest
stmt -> breakst
stmt -> continuest
stmt -> exitst
stmt -> execst
stmt -> execblk
stmt -> opfnst
stmt -> callstmt
stmt -> literalst
stmt -> sandboxst
stmt -> namespacest
stmt -> jsonst

# a JSON step written inline: {"op": "set", ...} or {"/path": value}
jsonst -> dictx

literalst -> 'literal' suite
sandboxst -> 'sandbox' '(' args ')' suite
namespacest -> 'namespace' IDENT
namespacest -> 'namespace' IDENT '=' expr

suite -> '{' block '}'

nls ->
nls -> nls NEWLINE

assign -> POINTER '=' expr
assign -> POINTER '[' ']' '=' expr
copy -> POINTER '<-' POINTER
copy -> POINTER '<-' POINTER '??' expr
copy -> POINTER '<-!' POINTER
del -> 'del' ptr_list
del -> 'del' '!' ptr_list
ptr_list -> POINTER
ptr_list -> ptr_list ',' POINTER
assertst -> 'assert' POINTER
assertst -> 'assert' POINTER '==' expr

ifst -> 'if' expr suite elifs else_opt
elifs ->
elifs -> elifs 'elif' expr suite
elifs -> elifs seps 'elif' expr suite
else_opt ->
else_opt -> 'else' suite
else_opt -> seps 'else' suite

foreachst -> 'foreach' IDENT 'in' expr suite
foreachst -> 'foreach' IDENT 'in' expr 'default' expr suite

whilest -> 'while' expr suite
dowhilest -> 'do' suite 'while' expr
dowhilest -> 'do' suite seps 'while' expr

tryst -> 'try' suite except_opt finally_opt
except_opt ->
except_opt -> 'except' suite
except_opt -> seps 'except' suite
finally_opt ->
finally_opt -> 'finally' suite
finally_opt -> seps 'finally' suite

defst -> 'def' IDENT '(' params ')' defopts suite failopt
params ->
params -> param_list
param_list -> IDENT
param_list -> param_list ',' IDENT
defopts ->
defopts -> 'context' '=' IDENT
failopt ->
failopt -> 'on_failure' suite
failopt -> seps 'on_failure' suite

returnst -> 'return'
returnst -> 'return' expr
raisest -> 'raise' expr
breakst -> 'break'
continuest -> 'continue'
exitst -> 'exit'
execst -> 'exec' POINTER
execst -> 'exec' POINTER 'merge'
execblk -> 'exec' suite
opfnst -> POINTER '=' opfn '(' args ')'
opfn -> 'serialize'
opfn -> 'deserialize'
opfn -> 'encode'
opfn -> 'decode'
opfn -> 'hash'
callstmt -> call

expr -> ternary
ternary -> coalesce '?' expr ':' ternary
ternary -> coalesce
coalesce -> coalesce '??' orx
coalesce -> orx
orx -> orx 'or' andx
orx -> andx
andx -> andx 'and' notx
andx -> notx
notx -> 'not' notx
notx -> cmp
cmp -> cmp cmpop addx
cmp -> addx
cmpop -> '=='
cmpop -> '!='
cmpop -> '<'
cmpop -> '<='
cmpop -> '>'
cmpop -> '>='
cmpop -> 'in'
addx -> addx '+' mulx
addx -> addx '-' mulx
addx -> mulx
mulx -> mulx '*' powx
mulx -> mulx '/' powx
mulx -> mulx '%' powx
mulx -> powx
powx -> unary '**' powx
powx -> unary
unary -> '-' unary
unary -> 'exists' POINTER
unary -> atom

atom -> INT
atom -> FLOAT
atom -> STRING
atom -> 'true'
atom -> 'false'
atom -> 'null'
atom -> POINTER
atom -> read
atom -> call
atom -> listx
atom -> dictx
atom -> evalx
atom -> '(' expr ')'

read -> '$(' POINTER ')'
read -> '$(' POINTER ')' 'raw'
read -> '$(' POINTER '??' expr ')'

call -> IDENT '(' args ')'
call -> 'raw' '(' expr ')'
args ->
args -> arg_list
args -> arg_list ','
arg_list -> arg
arg_list -> arg_list ',' arg
arg -> expr
arg -> IDENT ':' expr

listx -> '[' elems ']'
elems ->
elems -> expr_list
elems -> expr_list ','
expr_list -> expr
expr_list -> expr_list ',' expr

dictx -> '{' pairs '}'
pairs -> nls
pairs -> nls pair_list nls
pairs -> nls pair_list ',' nls
pair_list -> pair
pair_list -> pair_list ',' nls pair
pair -> STRING ':' expr
pair -> IDENT ':' expr

evalx -> 'eval' '{' block '}'
evalx -> 'eval' '{' block '}' 'select' POINTER

# Aggregate replies

AGGREGATE returns a map from each function's lowercase name, such as `count(*)` or `sum(a)`, to its result, in statement order.
With BY CHUNK it returns an array of rows `[coordinates..., results...]`, one per chunk with a present block that matches WHERE, in coordinate order.
COUNT(*) is an integer and returns zero without matching blocks. SUM, MIN and MAX of integer columns are integers or big numbers. AVG and float SUM are doubles. Float MIN and MAX use the double wire type, with f32 values printed at f32 precision. SUM, MIN, MAX and AVG return null over no value.
See [AGGREGATE](../reference/aggregate/aggregate.md#returns) for the rules.

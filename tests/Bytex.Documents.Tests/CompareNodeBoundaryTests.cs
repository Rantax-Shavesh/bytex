using Bytex.Documents.Runtime;

namespace Bytex.Documents.Tests;

// Why: cond.compare reads a connected b through EvalContext.Dec, which returns decimal?. The node used to
// collapse "no value" into decimal.MinValue and then reject that same sentinel, so a legitimate operand at
// the bottom of the decimal range was indistinguishable from an absent one. Absence is the null, never a value.
public sealed class CompareNodeBoundaryTests
{
    [Fact]
    public void A_connected_operand_equal_to_decimal_min_value_is_compared()
    {
        using NodeHarness h = new();
        INodeEvaluator compare = h.Create("cond.compare", new { op = "gt" }, inputs: ["a", "b"]);

        IReadOnlyDictionary<string, object?> result = h.Eval(compare, 1, new() { ["a"] = 0m, ["b"] = decimal.MinValue });

        // 0 > decimal.MinValue is true, so the operand must be compared, not treated as missing.
        Assert.Equal(true, result["out"]);
    }

    [Fact]
    public void A_connected_operand_without_a_value_is_still_absent()
    {
        using NodeHarness h = new();
        INodeEvaluator compare = h.Create("cond.compare", new { op = "gt" }, inputs: ["a", "b"]);

        IReadOnlyDictionary<string, object?> result = h.Eval(compare, 1, new() { ["a"] = 0m, ["b"] = null });

        Assert.Equal(false, result["out"]);
    }

    [Fact]
    public void An_unconnected_operand_uses_the_constant()
    {
        using NodeHarness h = new();
        INodeEvaluator compare = h.Create("cond.compare", new { op = "gt", value = 0m }, inputs: ["a"]);

        IReadOnlyDictionary<string, object?> result = h.Eval(compare, 1, new() { ["a"] = 1m });

        Assert.Equal(true, result["out"]);
    }
}

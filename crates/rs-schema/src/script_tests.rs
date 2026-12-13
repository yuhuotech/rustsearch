use super::*;
use serde_json::json;

#[test]
fn test_script_spec_parsing_and_entrypoints() {
    // Shorthand string form
    let s1 = ScriptSpec::from_es_json(&json!("1 + 2")).unwrap();
    assert_eq!(s1.source, "1 + 2");
    assert_eq!(s1.lang.as_deref(), Some("painless"));

    // Object with `inline`, `id`, `lang`, `params`
    let s2 = ScriptSpec::from_es_json(&json!({
        "inline": "params.x * 2",
        "id": "stored_1",
        "lang": "painless",
        "params": { "x": 5 }
    }))
    .unwrap();
    assert_eq!(s2.source, "params.x * 2");
    assert_eq!(s2.id.as_deref(), Some("stored_1"));

    // Stored script with only `id`
    let s3 = ScriptSpec::from_es_json(&json!({"id": "only_id"})).unwrap();
    assert_eq!(s3.id.as_deref(), Some("only_id"));

    // Error cases: missing source & id, non-string/non-object
    assert!(ScriptSpec::from_es_json(&json!({})).is_err());
    assert!(ScriptSpec::from_es_json(&json!(42)).is_err());

    // Non-object doc fails execute_doc_script_with_op
    let mut non_obj = json!([1, 2, 3]);
    assert!(execute_doc_script_with_op(&mut non_obj, &s1).is_err());

    // eval_script_value & eval_value_expr tolerate non-object docs
    assert_eq!(eval_script_value(&s1, &json!(null)).unwrap(), json!(3));
    assert_eq!(eval_value_expr("1 + 2", &json!(123), &Map::new()).unwrap(), json!(3));

    // Top-level break/continue returns Null in both execute_doc_script_with_op and eval_value_expr
    let mut doc = json!({});
    let brk = ScriptSpec::from_es_json(&json!("break;")).unwrap();
    assert_eq!(execute_doc_script_with_op(&mut doc, &brk).unwrap().return_value, Value::Null);
    assert_eq!(eval_value_expr("continue;", &doc, &Map::new()).unwrap(), Value::Null);

    // Runtime field emit(): single emit returns scalar, multiple emits return array
    let single_emit = ScriptSpec::from_es_json(&json!("emit(42);")).unwrap();
    assert_eq!(eval_script_value(&single_emit, &doc).unwrap(), json!(42));
    assert_eq!(eval_value_expr("emit(99);", &doc, &Map::new()).unwrap(), json!(99));

    let multi_emit = ScriptSpec::from_es_json(&json!("emit('a'); emit('b');")).unwrap();
    assert_eq!(eval_script_value(&multi_emit, &doc).unwrap(), json!(["a", "b"]));
    assert_eq!(
        eval_value_expr("emit(1); emit(2);", &doc, &Map::new()).unwrap(),
        json!([1, 2])
    );
}

#[test]
fn test_lexer_comments_escapes_regex_suffixes_and_errors() {
    let doc = json!({"name": "rust42"});
    let src = r#"
        // single line comment
        /* block
           comment */
        def a = "line1\n\t\r\\end";
        def n = 10L + 2.5d + 1.5f;
        def matched = ctx._source.name =~ /^rust\d+$/;
        return [a, n, matched];
    "#;
    let res = eval_value_expr(src, &doc, &Map::new()).unwrap();
    assert_eq!(res[0], json!("line1\n\t\r\\end"));
    assert_eq!(res[1], json!(14));
    assert_eq!(res[2], json!(true));

    // Invalid regex string via =~ returns false instead of panicking
    assert_eq!(
        eval_value_expr("'abc' =~ '[invalid'", &doc, &Map::new()).unwrap(),
        json!(false)
    );

    // Unterminated string -> error
    assert!(eval_value_expr("'unterminated", &doc, &Map::new()).is_err());
    // Unexpected character -> error
    assert!(eval_value_expr("1 @ 2", &doc, &Map::new()).is_err());
    // Missing expected token -> error
    assert!(eval_value_expr("if (true { 1 }", &doc, &Map::new()).is_err());
    // Expected property name after '.' -> error
    assert!(eval_value_expr("ctx.123", &doc, &Map::new()).is_err());
    // Unexpected token in primary -> error
    assert!(eval_value_expr(")", &doc, &Map::new()).is_err());
}

#[test]
fn test_control_flow_loops_ternary_and_operators() {
    let doc = json!({
        "arr": [1, 2, 3, 4, 5],
        "obj": {"a": 10, "b": 20},
        "num": 10
    });

    // Empty semicolons, uninitialized def, single-stmt if/else, ternary, unary + - !
    let r1 = eval_value_expr(
        r#"
        ;;
        def uninit;
        def out = 0;
        if (false) out = 1; else out = (true ? +5 : -5);
        def neg = -out;
        def inv = !false;
        if (true) { ; ; }
        return [uninit, out, neg, inv];
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(r1, json!([null, 5, -5, true]));

    // Ternary false branch + short-circuit && and ||
    let r2 = eval_value_expr(
        "def a = false ? 1 : 2; def b = false && (1 / 0 == 0); def c = true || false; def d = false || true; return [a, b, c, d];",
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(r2, json!([2, false, true, true]));

    // While loop with continue & break
    let r3 = eval_value_expr(
        r#"
        def i = 0;
        def sum = 0;
        while (i < 10) {
            i++;
            if (i % 2 == 0) continue;
            if (i > 7) break;
            sum += i;
        }
        return sum;
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(r3, json!(1 + 3 + 5 + 7));

    // Early return from while loop
    assert_eq!(
        eval_value_expr("while (true) { return 77; }", &doc, &Map::new()).unwrap(),
        json!(77)
    );

    // For-each without type keyword, iterating object keys & non-iterable scalar, with break/return
    let r4 = eval_value_expr(
        r#"
        def keys = [];
        for (k : ctx._source.obj) {
            keys.add(k);
        }
        for (x : 123) {
            keys.add(x);
        }
        def found = 0;
        for (def v : ctx._source.arr) {
            if (v == 3) break;
            found += v;
        }
        return [keys.size(), found];
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(r4, json!([2, 3]));

    // Early return from for-each
    assert_eq!(
        eval_value_expr("for (def v : [10, 20]) { return v; }", &doc, &Map::new()).unwrap(),
        json!(10)
    );

    // Classic for loop with omitted init/cond/step, post-decrement, break, return
    let r5 = eval_value_expr(
        r#"
        def n = 4;
        def acc = 0;
        for (;;) {
            if (n <= 0) break;
            acc += n;
            n--;
        }
        return acc;
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(r5, json!(10));

    assert_eq!(
        eval_value_expr("for (def i = 0; i < 5; i++) { if (i == 2) return 22; }", &doc, &Map::new())
            .unwrap(),
        json!(22)
    );

    // Bare return; returns Null
    assert_eq!(eval_value_expr("return;", &doc, &Map::new()).unwrap(), Value::Null);

    // If without else when condition is false
    assert_eq!(eval_value_expr("if (false) { 1; }", &doc, &Map::new()).unwrap(), Value::Null);

    // Arithmetic & comparison operators including div-by-0, mod-by-0, !=, <=, >, string cmp, float eq
    let r6 = eval_value_expr(
        r#"
        def sub = 10 - 3;
        def div0 = 10 / 0;
        def mod0 = 10 % 0;
        def mod1 = 10 % 3;
        def neq = (1 != 2);
        def leq = (3 <= 3);
        def gt = (5 > 2);
        def scmp = ('apple' < 'banana');
        def feq = (1.0 == 1);
        def fneq = ('a' == 1);
        return [sub, div0, mod0, mod1, neq, leq, gt, scmp, feq, fneq];
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(r6, json!([7, 0, 0, 1, true, true, true, true, true, false]));
}

#[test]
fn test_literals_identifiers_indexing_and_compound_assignments() {
    let mut doc = json!({
        "price": 100,
        "list": ["a", "b"],
        "map": {"k": "v"},
        "scalar": 7
    });
    let mut params = Map::new();
    params.insert("p".into(), json!(5));
    params.insert("fidx".into(), json!(2.0));

    // Array & Map literals (empty, non-empty, trailing comma)
    let lits = eval_value_expr(
        "return [[], [:], [1, 2,], ['x': 10, 'y': 20,]];",
        &doc,
        &params,
    )
    .unwrap();
    assert_eq!(lits, json!([[], {}, [1, 2], {"x": 10, "y": 20}]));

    // Bare identifiers: ctx, params, doc, direct param name, direct doc field, unknown ident
    let idents = eval_value_expr(
        "return [ctx['price'], ctx['_source']['price'], params['p'], params.p, p, price, doc['price'], unknown_ident, ctx.price, ctx.missing_field];",
        &doc,
        &params,
    )
    .unwrap();
    assert_eq!(
        idents,
        json!([100, 100, 5, 5, 5, 100, 100, null, 100, null])
    );

    // Direct bare `ctx`, `params`, `doc` object evaluation + `.empty` / `.length`
    let props = eval_value_expr(
        "def c = ctx; def pr = params; def d = doc; return [c.price, pr.p, d.price, ''.empty, [1,2].length, 'hi'.length, d.length, null.length, (42).length, null.empty, (42).empty, [:].empty];",
        &doc,
        &params,
    )
    .unwrap();
    assert_eq!(
        props,
        json!([100, 5, 100, true, 2, 2, 4, 0, 1, true, false, true])
    );

    // Indexing on Array (in-bounds & out-of-bounds), Object, and scalar
    let idx = eval_value_expr(
        "return [ctx._source.list[0], ctx._source.list[99], ctx._source.map['k'], ctx._source.scalar[0]];",
        &doc,
        &params,
    )
    .unwrap();
    assert_eq!(idx, json!(["a", null, "v", null]));

    // Compound assignments (+=, -=, *=, /=, %= including div0/mod0, string +=) & ctx.op reading
    let script = ScriptSpec {
        source: r#"
            def x = 20;
            x -= 5;
            x *= 2;
            x /= 3;
            x %= 4;
            def z = 10;
            z /= 0;
            def m = 10;
            m %= 0;
            def s = 'hi';
            s += '!';
            def op0 = ctx.op;
            ctx.op = 'noop';
            def op1 = ctx.op;
            ctx.op = 'delete';
            def op2 = ctx.op;
            ctx.op = 'index';
            // Path mutations: array resize, float-int index, negative index (key), non-object promoted
            ctx._source.list[params.fidx] = 'c';
            ctx._source.list[4] = 'e';
            ctx._source.scalar.nested = 'promoted';
            ctx._source.new_obj[0] = 'as_key';
            ctx._source.new_obj[-1] = 'neg_key';
            ctx._source.new_obj['str_key'] = 'ok';
            return [x, z, m, s, op0, op1, op2];
        "#
        .into(),
        id: None,
        lang: None,
        params,
    };
    let out = execute_doc_script_with_op(&mut doc, &script).unwrap();
    assert_eq!(out.op, ScriptOp::Index);
    assert_eq!(out.return_value, json!([2, 0, 0, "hi!", "index", "noop", "delete"]));
    assert_eq!(doc["list"], json!(["a", "b", "c", null, "e"]));
    assert_eq!(doc["scalar"]["nested"], json!("promoted"));
    assert_eq!(doc["new_obj"]["0"], json!("as_key"));
    assert_eq!(doc["new_obj"]["-1"], json!("neg_key"));
    assert_eq!(doc["new_obj"]["str_key"], json!("ok"));

    // TypeKw as expression statement (`String.valueOf(...)`) and invalid assignment target
    assert_eq!(
        eval_value_expr("String.valueOf(123);", &doc, &Map::new()).unwrap(),
        json!("123")
    );
    assert!(eval_value_expr("(1 + 2) = 3;", &doc, &Map::new()).is_err());
    // TypeKw assignment continuation (`String = 'ok'`)
    assert_eq!(
        eval_value_expr("String = 'ok';", &doc, &Map::new()).unwrap(),
        json!("ok")
    );
}

#[test]
fn test_all_builtin_methods_static_namespaces_math_and_mutations() {
    let mut doc = json!({
        "tags": ["a", "b", "c"],
        "meta": {"k1": 1, "k2": 2},
        "single": "one",
        "empty_slot": null
    });

    // Static namespaces: Integer, Long, Double, Float, String, Math.*
    let res = eval_value_expr(
        r#"
        def i = Integer.parseInt('42');
        def l = Long.parseLong('100');
        def d = Double.parseDouble('3.5');
        def f = Float.parseFloat('1.25');
        def sv = String.valueOf(true);
        def m = [
            Math.abs(-5),
            Math.max(2, 9),
            Math.min(2, 9),
            Math.floor(3.9),
            Math.ceil(3.1),
            Math.pow(2, 3),
            Math.round(Math.log(Math.exp(2))),
            Math.round(Math.log10(1000)),
            Math.exp(1000)
        ];
        return [i, l, d, f, sv, m];
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(
        res,
        json!([42, 100, 3.5, 1.25, "true", [5, 9, 2, 3, 4, 8, 2, 3, 0]])
    );

    // String & Collection read-only methods
    let methods = eval_value_expr(
        r#"
        def s = 'Hello World';
        return [
            s.toUpperCase(),
            s.startsWith('Hello'),
            s.endsWith('World'),
            s.indexOf('World'),
            s.indexOf('Missing'),
            s.substring(0, 5),
            s.substring(6),
            s.substring(50, 60),
            s.replace('World', 'Rust'),
            'a1b2'.replaceAll('\\d', '#'),
            'a1b2'.replaceAll('[bad', '#'),
            'a,b,c'.split(','),
            'a[b[c'.split('['),
            'a.b.c'.splitOnToken('.'),
            ctx._source.tags.contains('b'),
            (123).contains('1'),
            ctx._source.meta.containsKey('k1'),
            ctx._source.tags.get(1),
            ctx._source.tags.get(99),
            ctx._source.meta.get('k2'),
            (123).get(0),
            (123).toString(),
            ctx._source.tags.isEmpty(),
            '   '.trim().isEmpty()
        ];
        "#,
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(
        methods,
        json!([
            "HELLO WORLD",
            true,
            true,
            6,
            -1,
            "Hello",
            "World",
            "",
            "Hello Rust",
            "a#b#",
            "a1b2",
            ["a", "b", "c"],
            ["a", "b", "c"],
            ["a", "b", "c"],
            true,
            false,
            true,
            "b",
            null,
            2,
            null,
            "123",
            false,
            true
        ])
    );

    // Mutating methods (.add, .remove, .put) on ctx._source, root ctx._source, and locals
    let mut_script_ok = ScriptSpec::from_es_json(&json!({
        "source": r#"
            ctx._source.put('root_added', [1, true, null, ['a': 'b']]);
            ctx._source.empty_slot.add('first');
            ctx._source.single.add('two');
            def rm_idx = ctx._source.tags.remove(0);
            def rm_val = ctx._source.tags.remove('c');
            def rm_miss = ctx._source.tags.remove('zzz');
            def rm_obj = ctx._source.meta.remove('k1');
            def scalar_local = 42;
            def rm_scalar = scalar_local.remove('x');
            ctx._source.promoted = 1;
            ctx._source.promoted.put('k', 'v');
            def local_arr = [10];
            local_arr.add(20);
            def local_map = [:];
            local_map.put('a', 1);
            return [rm_idx, rm_val, rm_miss, rm_obj, rm_scalar, local_arr, local_map];
        "#
    }))
    .unwrap();
    let out = execute_doc_script_with_op(&mut doc, &mut_script_ok).unwrap();
    assert_eq!(
        out.return_value,
        json!(["a", "c", null, 1, null, [10, 20], {"a": 1}])
    );
    assert_eq!(doc["empty_slot"], json!(["first"]));
    assert_eq!(doc["single"], json!(["one", "two"]));
    assert_eq!(doc["tags"], json!(["b"]));
    assert_eq!(doc["promoted"], json!({"k": "v"}));

    // Error branches for calls & methods
    assert!(eval_value_expr("unknown_fn(1)", &doc, &Map::new()).is_err());
    assert!(eval_value_expr("(1)(2)", &doc, &Map::new()).is_err());
    assert!(eval_value_expr("Math.unknownOp(1)", &doc, &Map::new()).is_err());
    assert!(eval_value_expr("'abc'.noSuchMethod()", &doc, &Map::new()).is_err());
    assert!(eval_value_expr("unknown_var.add(1)", &doc, &Map::new()).is_err());
    // Fractional index key fallback in extract_doc_path
    let mut frac_doc = json!({"obj": {}});
    let frac_script = ScriptSpec::from_es_json(&json!("ctx._source.obj[1.5] = 'v';")).unwrap();
    execute_doc_script(&mut frac_doc, &frac_script).unwrap();
    assert_eq!(frac_doc["obj"]["1.5"], json!("v"));

    // Truthiness & type coercion helper branches
    let helpers = eval_value_expr(
        "return [(0 ? 1 : 0), ('' ? 1 : 0), ([] ? 1 : 0), ([:] ? 1 : 0), ([1] ? 1 : 0), (['a':1] ? 1 : 0), ('3.5' * 2), (true * 5), (null + 1), ([1] + 'x')];",
        &doc,
        &Map::new(),
    )
    .unwrap();
    assert_eq!(helpers, json!([0, 0, 0, 0, 1, 1, 7, 5, 1, "[1]x"]));
}

#[test]
fn test_sandbox_limits_steps_depth_memory_string_and_collections() {
    let mut doc = json!({"arr": [], "obj": {}});

    // 1. Execution step limit (MAX_EXEC_STEPS)
    let inf = ScriptSpec::from_es_json(&json!("while (true) {}")).unwrap();
    let err_steps = execute_doc_script_with_op(&mut doc, &inf).unwrap_err();
    assert!(err_steps.to_string().contains("step limit"));

    // 2. Evaluation depth limit (MAX_EVAL_DEPTH = 64) without hitting parse depth
    // Left-associative addition parses in O(1) stack depth, but evaluates recursively
    let deep_eval = format!("1{}", " + 1".repeat(70));
    let err_depth = eval_value_expr(&deep_eval, &doc, &Map::new()).unwrap_err();
    assert!(err_depth.to_string().contains("evaluation depth"));

    // 3. String += exceeding MAX_STRING_BYTES (1MB)
    let mut big_params = Map::new();
    big_params.insert("big".into(), json!("a".repeat(600_000)));
    let str_bomb = ScriptSpec {
        source: "def s = params.big; s += params.big;".into(),
        id: None,
        lang: None,
        params: big_params,
    };
    let err_str = execute_doc_script_with_op(&mut doc, &str_bomb).unwrap_err();
    assert!(err_str.to_string().contains("maximum allowed length"));

    // 4. Memory allocation limit (MAX_ALLOC_BYTES = 4MB)
    let mut mem_params = Map::new();
    mem_params.insert("chunk".into(), json!("x".repeat(250_000)));
    let mem_bomb = ScriptSpec {
        source: "for (def i = 0; i < 20; i++) { ctx._source.arr.add(params.chunk); }".into(),
        id: None,
        lang: None,
        params: mem_params,
    };
    let err_mem = execute_doc_script_with_op(&mut doc, &mem_bomb).unwrap_err();
    assert!(err_mem.to_string().contains("memory allocation limit"));

    // 5. Array index exceeding MAX_COLLECTION_LEN
    let mut arr_doc = json!({"arr": []});
    let idx_oob = ScriptSpec::from_es_json(&json!("ctx._source.arr[70000] = 1;")).unwrap();
    let err_idx = execute_doc_script_with_op(&mut arr_doc, &idx_oob).unwrap_err();
    assert!(err_idx.to_string().contains("maximum collection size"));

    // 6. Array .add exceeding MAX_COLLECTION_LEN
    let mut full_arr_doc = json!({"arr": vec![0; MAX_COLLECTION_LEN]});
    let add_overflow = ScriptSpec::from_es_json(&json!("ctx._source.arr.add(1);")).unwrap();
    let err_arr = execute_doc_script_with_op(&mut full_arr_doc, &add_overflow).unwrap_err();
    assert!(err_arr.to_string().contains("maximum length"));

    // 7. Object path & .put exceeding MAX_COLLECTION_LEN
    let mut big_map = Map::with_capacity(MAX_COLLECTION_LEN);
    for i in 0..MAX_COLLECTION_LEN {
        big_map.insert(format!("k{i}"), Value::Null);
    }
    let mut full_map_doc = json!({"obj": Value::Object(big_map)});
    let key_overflow = ScriptSpec::from_es_json(&json!("ctx._source.obj.extra_key = 1;")).unwrap();
    let err_key = execute_doc_script_with_op(&mut full_map_doc, &key_overflow).unwrap_err();
    assert!(err_key.to_string().contains("maximum key limit"));

    let put_overflow =
        ScriptSpec::from_es_json(&json!("ctx._source.obj.put('extra_key', 1);")).unwrap();
    let err_put = execute_doc_script_with_op(&mut full_map_doc, &put_overflow).unwrap_err();
    assert!(err_put.to_string().contains("maximum key limit"));
}

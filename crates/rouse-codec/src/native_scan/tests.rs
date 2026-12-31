//! Unit-, golden- и fuzz-тесты сканера и сборщика `FORMAT Native`.

mod golden_fixtures;

use super::*;
use golden_fixtures::*;

fn hex_to_bytes(s: &str) -> Vec<u8> {
    fn nib(b: u8) -> u8 {
        match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            other => panic!("bad hex char {other}"),
        }
    }
    assert_eq!(s.len() % 2, 0, "odd hex length");
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| (nib(pair[0]) << 4) | nib(pair[1]))
        .collect()
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
}

/// Режет данные колонки в исходном пакете по диапазону строк `[r0, r1)` в компактные байты
/// валидного Native-подблока этой колонки (перебазирует оффсеты `Array` от 0).
fn slice_rows(buf: &[u8], span: &NativeValueSpan, layout: &Layout, r0: u64, r1: u64) -> Vec<u8> {
    match (layout, &span.kind) {
        (Layout::Fixed(w), NativeSpanKind::Flat) => {
            let start = span.range.start + (r0 as usize) * w;
            let end = span.range.start + (r1 as usize) * w;
            buf[start..end].to_vec()
        }
        (Layout::String, NativeSpanKind::Flat) => {
            let mut r = Reader {
                buf,
                pos: span.range.start,
            };
            for _ in 0..r0 {
                let l = r.read_varint(5).unwrap();
                r.take(l).unwrap();
            }
            let s0 = r.pos;
            for _ in r0..r1 {
                let l = r.read_varint(5).unwrap();
                r.take(l).unwrap();
            }
            buf[s0..r.pos].to_vec()
        }
        (
            Layout::Nullable(inner),
            NativeSpanKind::Nullable {
                null_map,
                inner: ispan,
            },
        ) => {
            let a = null_map.start + r0 as usize;
            let b = null_map.start + r1 as usize;
            let mut out = buf[a..b].to_vec();
            out.extend_from_slice(&slice_rows(buf, ispan, inner, r0, r1));
            out
        }
        (
            Layout::Array(inner),
            NativeSpanKind::Array {
                offsets,
                inner: ispan,
                ..
            },
        ) => {
            let mut offs: Vec<u64> = Vec::new();
            for i in r0..r1 {
                let p = offsets.start + (i as usize) * 8;
                let arr: [u8; 8] = buf[p..p + 8].try_into().unwrap();
                offs.push(u64::from_le_bytes(arr));
            }
            let base = if r0 > 0 {
                let p = offsets.start + ((r0 - 1) as usize) * 8;
                let arr: [u8; 8] = buf[p..p + 8].try_into().unwrap();
                u64::from_le_bytes(arr)
            } else {
                0
            };
            let last = offs.last().copied().unwrap_or(base);
            let mut out = Vec::new();
            for o in offs {
                out.extend_from_slice(&(o - base).to_le_bytes());
            }
            out.extend_from_slice(&slice_rows(buf, ispan, inner, base, last));
            out
        }
        _ => panic!("span/layout mismatch"),
    }
}

/// Собирает валидный мини Native-пакет из 1 блока по срезу строк `[r0, r1)` большого блока
/// с произвольным порядком колонок `col_order` (индексы в `scan.blocks[0].columns` — уже отсортированы).
fn make_mini_packet(
    big: &[u8],
    scan: &NativeScanResult,
    col_order: &[usize],
    r0: u64,
    r1: u64,
) -> Vec<u8> {
    let bcols = &scan.blocks[0].columns;
    let mut out = Vec::new();
    put_varint(&mut out, col_order.len() as u64);
    put_varint(&mut out, r1 - r0);
    for &ci in col_order {
        let c = &bcols[ci];
        let ty_str = std::str::from_utf8(&big[c.ch_type.clone()]).unwrap();
        let layout = parse_layout(ty_str, 0).unwrap();
        out.extend_from_slice(&big[c.header.clone()]);
        out.extend_from_slice(&slice_rows(big, &c.span, &layout, r0, r1));
    }
    out
}

#[test]
fn golden_supported_types_end_at_eof() {
    assert!(COMPLEX_10_ROWS_SQL.contains("FORMAT Native"));
    assert!(!SUPPORTED_SINGLE_COL.is_empty());
    for (label, expected_rows, hex) in SUPPORTED_SINGLE_COL {
        let bytes = hex_to_bytes(hex);
        let scan = scan_native(&bytes).unwrap_or_else(|e| panic!("{label} failed to scan: {e:?}"));
        assert_eq!(scan.blocks.len(), 1, "{label}: expected 1 block");
        assert_eq!(scan.blocks[0].num_rows, *expected_rows, "{label}: rows");
        assert_eq!(scan.total_rows, *expected_rows, "{label}: total_rows");
        assert_eq!(scan.disposition, NativeDisposition::Coalesce, "{label}");
        assert_eq!(scan.blocks[0].columns.len(), 1, "{label}");
        let col = &scan.blocks[0].columns[0];
        assert_eq!(
            col.data_range().end,
            bytes.len(),
            "{label}: data end != EOF"
        );
        assert_eq!(col.span.range.end, bytes.len(), "{label}: span end != EOF");
        assert!(col.header.end <= col.data_range().start && col.name.end <= col.ch_type.start);
    }
}

#[test]
fn golden_complex_assembly_byte_equal_to_ch() {
    // Эталон: настоящий блок CH 26.12.11.7 из 10 строк и 12 типизированных колонок.
    let big = hex_to_bytes(COMPLEX_10_ROWS_HEX);
    let big_scan = scan_native(&big).unwrap();
    assert_eq!(big_scan.blocks.len(), 1);
    assert_eq!(big_scan.total_rows, 10);
    assert_eq!(big_scan.blocks[0].columns.len(), 12);
    let cols = &big_scan.blocks[0].columns;
    // Проверяем что `columns` отсортированы по имени и покрывают ожидаемые tricky-типы.
    let type_names: Vec<&str> = cols
        .iter()
        .map(|c| std::str::from_utf8(&big[c.ch_type.clone()]).unwrap())
        .collect();
    for expected in [
        "Decimal(18, 2)",
        "Nullable(String)",
        "Nullable(UInt64)",
        "Array(UInt64)",
        "Array(Nullable(String))",
        "Date",
        "DateTime",
        "DateTime64(3, 'UTC')",
        "UUID",
        "FixedString(4)",
    ] {
        assert!(
            type_names.contains(&expected),
            "missing {expected} in {type_names:?}"
        );
    }

    // Режем эталонный блок на мини-пакеты с ПЕРЕМЕШАННЫМ порядком колонок в шапках и разным числом строк.
    let ranges = [(0u64, 1u64), (1, 2), (2, 5), (5, 6), (6, 10)];
    let perms: [Vec<usize>; 5] = [
        (0..12).collect(),
        (0..12).rev().collect(),
        vec![11, 0, 7, 3, 9, 1, 5, 2, 10, 4, 8, 6],
        vec![0; 12],
        vec![5, 2, 9, 0, 11, 4, 7, 1, 10, 6, 3, 8],
    ];
    let mut perms = perms;
    perms[3] = (0..12).map(|i| (i * 5 + 4) % 12).collect(); // gcd(5,12)=1 -> перестановка

    let mut minis = Vec::new();
    for (idx, &(r0, r1)) in ranges.iter().enumerate() {
        let pkt = make_mini_packet(&big, &big_scan, &perms[idx], r0, r1);
        let ms = scan_native(&pkt).unwrap_or_else(|e| panic!("mini {idx} scan failed: {e:?}"));
        assert_eq!(ms.disposition, NativeDisposition::Coalesce);
        assert_eq!(ms.total_rows, r1 - r0);
        assert_eq!(ms.blocks[0].num_rows, r1 - r0);
        minis.push((pkt, ms));
    }

    // Собираем через чистый build_native_block в правильном порядке строк (порядок minis = порядок строк).
    let total_rows: u64 = minis.iter().map(|(_, s)| s.total_rows).sum();
    let mut col_inputs: Vec<NativeColumnInput<'_>> = Vec::new();
    for c in 0..12 {
        let first_col = &minis[0].1.blocks[0].columns[c];
        let header = &minis[0].0[first_col.header.clone()];
        let mut segments = Vec::new();
        for (pkt, ms) in &minis {
            // Внутри пакета из нескольких блоков сегменты одной колонки складываются по порядку блоков.
            for blk in &ms.blocks {
                segments.push(NativeDataRef {
                    buf: pkt.as_slice(),
                    span: &blk.columns[c].span,
                });
            }
        }
        col_inputs.push(NativeColumnInput { header, segments });
    }
    let built = build_native_block(total_rows, &col_inputs).unwrap();
    assert_eq!(
        built.as_ref(),
        big.as_slice(),
        "собранный блок обязан побайтово совпадать с эталоном CH"
    );
    // И повторный скан собранного блока тоже валиден.
    let re_scan = scan_native(&built).unwrap();
    assert_eq!(re_scan.total_rows, 10);
    assert_eq!(re_scan.disposition, NativeDisposition::Coalesce);
}

#[test]
fn golden_split_halves_produce_valid_blocks_with_expected_rows() {
    let big = hex_to_bytes(COMPLEX_10_ROWS_HEX);
    let big_scan = scan_native(&big).unwrap();
    // 5 однострочных участников в разном порядке колонок -> половины [0..2] и [2..5].
    let perms: Vec<Vec<usize>> = (0..5)
        .map(|i| (0..12).map(|k| (k * 5 + i * 7) % 12).collect())
        .collect();
    // gcd(5,12)=1 для фиксированного i, но смещение i*7 перестановку не портит.
    let mut minis = Vec::new();
    for i in 0..5u64 {
        let pkt = make_mini_packet(&big, &big_scan, &perms[i as usize], i, i + 1);
        let ms = scan_native(&pkt).unwrap();
        minis.push((pkt, ms));
    }

    let build_subset = |subset: &[(Vec<u8>, NativeScanResult)]| -> Bytes {
        let total_rows: u64 = subset.iter().map(|(_, s)| s.total_rows).sum();
        let mut inputs = Vec::new();
        for c in 0..12 {
            let header = &subset[0].0[subset[0].1.blocks[0].columns[c].header.clone()];
            let mut segments = Vec::new();
            for (pkt, ms) in subset {
                for blk in &ms.blocks {
                    segments.push(NativeDataRef {
                        buf: pkt.as_slice(),
                        span: &blk.columns[c].span,
                    });
                }
            }
            inputs.push(NativeColumnInput { header, segments });
        }
        build_native_block(total_rows, &inputs).unwrap()
    };

    let left = build_subset(&minis[0..2]);
    let right = build_subset(&minis[2..5]);
    let ls = scan_native(&left).unwrap();
    let rs = scan_native(&right).unwrap();
    assert_eq!(ls.blocks.len(), 1);
    assert_eq!(rs.blocks.len(), 1);
    assert_eq!(ls.total_rows, 2);
    assert_eq!(rs.total_rows, 3);

    // Левая половина = срез строк 0..2 исходного CH-блока в каноническом порядке колонок!
    let left_expected_data: Vec<u8> = {
        let mut b = Vec::new();
        put_varint(&mut b, 12);
        put_varint(&mut b, 2);
        for c in &big_scan.blocks[0].columns {
            b.extend_from_slice(&big[c.header.clone()]);
            let ty = std::str::from_utf8(&big[c.ch_type.clone()]).unwrap();
            let layout = parse_layout(ty, 0).unwrap();
            b.extend_from_slice(&slice_rows(&big, &c.span, &layout, 0, 2));
        }
        b
    };
    assert_eq!(left.as_ref(), left_expected_data.as_slice());
}

#[test]
fn multi_block_packet_coalesce_and_direct_dispositions() {
    let mut m1 = Vec::new();
    // Блок 1: 2 колонки (b, a) — переставим вручную из одноколоночных? Построим из комплексного блока.
    let big = hex_to_bytes(COMPLEX_10_ROWS_HEX);
    let big_scan = scan_native(&big).unwrap();
    let b1 = make_mini_packet(&big, &big_scan, &[2, 0, 1], 0, 2);
    // Пакет с ДВУМЯ блоками одного набора колонок в разном порядке:
    // b2 содержит ТЕ ЖЕ 3 колонки, но в другом порядке шапки. Построим b2 с набором ровно b1.
    let mut b2 = Vec::new();
    put_varint(&mut b2, 3);
    put_varint(&mut b2, 1);
    let bcols = &big_scan.blocks[0].columns;
    for &ci in &[0usize, 1, 2] {
        let c = &bcols[ci];
        b2.extend_from_slice(&big[c.header.clone()]);
        let ty = std::str::from_utf8(&big[c.ch_type.clone()]).unwrap();
        let layout = parse_layout(ty, 0).unwrap();
        b2.extend_from_slice(&slice_rows(&big, &c.span, &layout, 4, 5));
    }
    // b1 имеет 3 колонки [2,0,1] = тот же набор {0,1,2}.
    m1.extend_from_slice(&b1);
    m1.extend_from_slice(&b2);
    let scan1 = scan_native(&m1).unwrap();
    assert_eq!(scan1.blocks.len(), 2);
    assert_eq!(scan1.total_rows, 3);
    assert_eq!(scan1.disposition, NativeDisposition::Coalesce);

    // Мультиблочный пакет с РАЗНЫМИ наборами колонок -> Direct (без ошибки сканера).
    let b_other = make_mini_packet(&big, &big_scan, &[0, 1], 0, 1);
    let mut mixed = Vec::new();
    mixed.extend_from_slice(&b1);
    mixed.extend_from_slice(&b_other);
    let ms = scan_native(&mixed).unwrap();
    assert_eq!(ms.blocks.len(), 2);
    assert_eq!(ms.disposition, NativeDisposition::Direct);

    // nc = 0, nr = 0 — структурно корректный пустой блок -> Direct.
    let nc0 = [0u8, 0u8];
    let s0 = scan_native(&nc0).unwrap();
    assert_eq!(s0.blocks.len(), 1);
    assert_eq!(s0.disposition, NativeDisposition::Direct);

    // Пакет из 1 блока с nc=0, nr=5 (0 колонок) — тоже Direct.
    let nc0_rows = [0u8, 5u8];
    let s0r = scan_native(&nc0_rows).unwrap();
    assert_eq!(s0r.disposition, NativeDisposition::Direct);
}

#[test]
fn duplicate_column_names_go_direct_not_coalesce() {
    // Колонки (a UInt64, a UInt64) с валидными данными -> структура Ok, но disposition Direct.
    let mut pkt = vec![2u8, 1u8];
    for _ in 0..2 {
        pkt.push(1);
        pkt.push(b'a');
        pkt.push(6);
        pkt.extend_from_slice(b"UInt64");
        pkt.extend_from_slice(&7u64.to_le_bytes());
    }
    let scan = scan_native(&pkt).unwrap();
    assert_eq!(scan.disposition, NativeDisposition::Direct);
}

#[test]
fn unsupported_types_classified_as_unsupported() {
    for (label, hex) in UNSUPPORTED_REAL_CH {
        let bytes = hex_to_bytes(hex);
        let err = scan_native(&bytes).unwrap_err();
        assert_eq!(
            err.reason,
            NativeRejectReason::UnsupportedType,
            "{label}: {err:?}"
        );
        assert_eq!(err.reason.as_str(), "unsupported_type");
        assert!(err.detail.chars().count() <= 64);
        assert!(
            err.detail.contains("Tuple")
                || err.detail.contains("LowCardinality")
                || err.detail.contains("Map"),
            "{label} detail: {}",
            err.detail
        );
    }

    // Неизвестный конструктор и Float16 (отсутствует в CH 26.12).
    for ty in [
        "CustomType",
        "Float16",
        "Variant(UInt8, String)",
        "DateTime(1, 2)",
        "DateTime64('UTC')",
    ] {
        let mut pkt = vec![1u8, 1u8, 1u8, b'x'];
        put_varint(&mut pkt, ty.len() as u64);
        pkt.extend_from_slice(ty.as_bytes());
        pkt.extend_from_slice(&[0u8; 64]);
        let err = scan_native(&pkt).unwrap_err();
        assert_eq!(err.reason, NativeRejectReason::UnsupportedType, "{ty}");
    }

    // Бинарный мусор вместо печатной строки типа (не UTF-8) -> unsupported_type, а не паника.
    let non_utf8_ty = [1u8, 1u8, 1u8, b'x', 4u8, 0xff, 0xfe, 0xfd, 0xfc];
    let err = scan_native(&non_utf8_ty).unwrap_err();
    assert_eq!(err.reason, NativeRejectReason::UnsupportedType);

    // Сверхглубокая вложенность Array(...) > MAX_TYPE_DEPTH — не переполняет стек и даёт unsupported_type.
    let mut deep_ty = String::new();
    for _ in 0..200 {
        deep_ty.push_str("Array(");
    }
    deep_ty.push_str("UInt8");
    for _ in 0..200 {
        deep_ty.push(')');
    }
    let mut pkt = vec![1u8, 1u8, 1u8, b'x'];
    put_varint(&mut pkt, deep_ty.len() as u64);
    pkt.extend_from_slice(deep_ty.as_bytes());
    let err = scan_native(&pkt).unwrap_err();
    assert_eq!(err.reason, NativeRejectReason::UnsupportedType);

    // Исключительно скобки и кавычки в параметрах типа — итеративный парсер без стека.
    let weird_ty = format!(
        "Tuple({}{}{})",
        "(".repeat(5000),
        "'".repeat(3),
        ")".repeat(5000)
    );
    let mut pkt2 = vec![1u8, 1u8, 1u8, b'x'];
    put_varint(&mut pkt2, weird_ty.len() as u64);
    pkt2.extend_from_slice(weird_ty.as_bytes());
    let err2 = scan_native(&pkt2).unwrap_err();
    assert_eq!(err2.reason, NativeRejectReason::UnsupportedType);
}

#[test]
fn datetime_tz_verbatim_and_decimal_explicit_types() {
    // Проверяем `DateTime('TZ')` (4 байта) и явные `Decimal32(S)`/`Decimal(P, S)` в строке типа.
    let mut pkt = Vec::new();
    put_varint(&mut pkt, 2);
    put_varint(&mut pkt, 1);
    let mut push_col = |name: &str, ty: &str, data: &[u8]| {
        put_varint(&mut pkt, name.len() as u64);
        pkt.extend_from_slice(name.as_bytes());
        put_varint(&mut pkt, ty.len() as u64);
        pkt.extend_from_slice(ty.as_bytes());
        pkt.extend_from_slice(data);
    };
    push_col("ts", "DateTime('Europe/Moscow')", &123u32.to_le_bytes());
    push_col("d", "Decimal(10, 2)", &42i64.to_le_bytes());
    let s = scan_native(&pkt).unwrap();
    assert_eq!(s.disposition, NativeDisposition::Coalesce);
    assert_eq!(s.blocks[0].columns.len(), 2);
    // После сортировки по имени первая колонка — d (во входе была второй), вторая — ts.
    assert_eq!(
        s.blocks[0].columns[1].data_range().end,
        s.blocks[0].columns[0].header.start
    );
    assert_eq!(s.blocks[0].columns[0].data_range().end, pkt.len());
}

#[test]
fn malformed_reasons_are_bounded_and_specific() {
    // bad_varint: 10 байт с continuation bit у num_columns.
    let long_varint = [0x80u8; 10];
    let e1 = scan_native(&long_varint).unwrap_err();
    assert_eq!(e1.reason, NativeRejectReason::BadVarint);

    // bad_varint: длина String > 5 байт varint.
    let mut p2 = vec![1u8, 1u8, 1u8, b's', 6u8];
    p2.extend_from_slice(b"String");
    p2.extend_from_slice(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01]);
    let e2 = scan_native(&p2).unwrap_err();
    assert_eq!(e2.reason, NativeRejectReason::BadVarint);

    // u64::MAX varint в num_columns и num_rows -> ошибка без паники/аллокации.
    let u64max_varint: [u8; 10] = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    let e3 = scan_native(&u64max_varint).unwrap_err();
    assert!(matches!(
        e3.reason,
        NativeRejectReason::BadVarint | NativeRejectReason::Truncated
    ));

    // trailing_bytes: валидный блок + битый хвост из одного байта 0x80.
    let good = hex_to_bytes(SUPPORTED_SINGLE_COL[0].2);
    let mut with_tail = good.clone();
    with_tail.push(0x80);
    let e4 = scan_native(&with_tail).unwrap_err();
    assert_eq!(e4.reason, NativeRejectReason::TrailingBytes);

    // Немонотонные оффсеты Array(UInt64): offsets = [5, 3] -> bad_varint.
    let mut arr_pkt = vec![1u8, 2u8, 1u8, b'a', 13u8];
    arr_pkt.extend_from_slice(b"Array(UInt64)");
    arr_pkt.extend_from_slice(&5u64.to_le_bytes());
    arr_pkt.extend_from_slice(&3u64.to_le_bytes());
    arr_pkt.extend_from_slice(&[0u8; 5 * 8]);
    let e5 = scan_native(&arr_pkt).unwrap_err();
    assert_eq!(e5.reason, NativeRejectReason::BadVarint);

    // Все причины имеют ожидаемые фиксированные строки и индексы.
    assert_eq!(NativeRejectReason::ALL.len(), 4);
    let names: Vec<&str> = NativeRejectReason::ALL.iter().map(|r| r.as_str()).collect();
    assert_eq!(
        names,
        [
            "truncated",
            "bad_varint",
            "trailing_bytes",
            "unsupported_type"
        ]
    );
    for (i, r) in NativeRejectReason::ALL.iter().enumerate() {
        assert_eq!(r.index(), i);
    }
}

struct XorShift64(u64);
impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next_u64() % (bound.max(1) as u64)) as usize
    }
}

#[test]
fn fuzz_prefixes_and_mutations_never_panic_or_oom() {
    let big = hex_to_bytes(COMPLEX_10_ROWS_HEX);
    // 1. Каждый префикс одиночного блока строго короче пакета — обязан быть Err (никакого ложного Coalesce).
    for k in 0..big.len() {
        assert!(
            scan_native(&big[..k]).is_err(),
            "prefix len {k} unexpectedly parsed Ok"
        );
    }
    // 2. Мультиблочный пакет: префикс валиден ТОЛЬКО ровно на границе первого блока.
    let m1 = make_mini_packet(&big, &scan_native(&big).unwrap(), &[3, 1, 2, 0], 0, 2);
    let m2 = make_mini_packet(&big, &scan_native(&big).unwrap(), &[0, 2, 1, 3], 2, 5);
    let mut two = m1.clone();
    two.extend_from_slice(&m2);
    for k in 0..two.len() {
        let res = scan_native(&two[..k]);
        if k == m1.len() {
            assert!(res.is_ok(), "prefix at exact 1st block boundary must parse");
        } else {
            assert!(
                res.is_err(),
                "partial multi-block prefix {k} must not parse Ok"
            );
        }
    }

    // 3. Целевые вставки экстремальных varint в длину типа/строки/num_rows/num_columns.
    let u64max_varint = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    for pos in [0usize, 1, 2, 4, 7, 12] {
        if pos <= big.len() {
            let mut m = big.clone();
            let n = u64max_varint.len().min(m.len() - pos);
            m[pos..pos + n].copy_from_slice(&u64max_varint[..n]);
            let _ = scan_native(&m);
        }
    }

    // 4. 20 000 случайных мутаций шапки/varint длин (seed фиксирован, без внешних крейтов).
    let start = std::time::Instant::now();
    let mut rng = XorShift64(0x9E37_79B9_7F4A_7C15);
    let mut ok_count = 0usize;
    for iter in 0..20_000usize {
        let mut buf = if iter % 2 == 0 {
            big.clone()
        } else {
            // короткий пакет со String/Array, чтобы чаще попадать в поля varint
            make_mini_packet(
                &big,
                &scan_native(&big).unwrap(),
                &[0, 2, 3, 5, 6, 11],
                0,
                2,
            )
        };
        let n_mut = 1 + rng.below(4);
        for _ in 0..n_mut {
            let idx = rng.below(buf.len().clamp(1, 80));
            let idx = if rng.below(4) == 0 {
                rng.below(buf.len())
            } else {
                idx
            };
            buf[idx] = (rng.next_u64() & 0xff) as u8;
        }
        if rng.below(10) == 0 {
            let cut = rng.below(buf.len() + 1);
            buf.truncate(cut);
        }
        if let Ok(s) = scan_native(&buf) {
            ok_count += 1;
            // Для каждого Ok сборка подмножества обязана не паниковать.
            if s.disposition == NativeDisposition::Coalesce && !s.blocks.is_empty() {
                let c = s.blocks[0].columns.len();
                let mut inputs = Vec::new();
                for col_i in 0..c {
                    let col = &s.blocks[0].columns[col_i];
                    let header = &buf[col.header.clone()];
                    let mut segments = Vec::new();
                    for blk in &s.blocks {
                        segments.push(NativeDataRef {
                            buf: buf.as_slice(),
                            span: &blk.columns[col_i].span,
                        });
                    }
                    inputs.push(NativeColumnInput { header, segments });
                }
                if let Ok(built) = build_native_block(s.total_rows, &inputs) {
                    assert!(
                        scan_native(&built).is_ok(),
                        "rebuilt block from mutated ok packet must re-scan"
                    );
                }
            }
        }
    }
    let elapsed = start.elapsed();
    eprintln!("fuzz 20k mutations elapsed: {elapsed:?}, ok={ok_count}");
    assert!(elapsed.as_secs() < 10, "fuzz too slow: {elapsed:?}");
}

#[test]
fn date32_ipv6_extra_golden_widths_and_byte_equal_assembly() {
    assert!(DATE32_IPV6_6_ROWS_SQL.contains("FORMAT Native"));
    for (label, rows, hex) in EXTRA_WIDTH_GOLDEN {
        let bytes = hex_to_bytes(hex);
        let scan = scan_native(&bytes).unwrap_or_else(|e| panic!("{label} scan failed: {e:?}"));
        assert_eq!(scan.blocks.len(), 1, "{label}");
        assert_eq!(scan.total_rows, *rows, "{label}");
        assert_eq!(scan.disposition, NativeDisposition::Coalesce, "{label}");
        assert_eq!(
            scan.blocks[0].columns[0].data_range().end,
            bytes.len(),
            "{label}: data slice end != EOF"
        );
    }

    // Полный мультиблочный эталон с Date32 (включая отрицательные дни до 1970), IPv6 и Nullable(Date32).
    let big = hex_to_bytes(DATE32_IPV6_6_ROWS_HEX);
    let big_scan = scan_native(&big).unwrap();
    assert_eq!(big_scan.blocks.len(), 1);
    assert_eq!(big_scan.total_rows, 6);
    assert_eq!(big_scan.disposition, NativeDisposition::Coalesce);
    let cols = &big_scan.blocks[0].columns;
    let names: Vec<&[u8]> = cols.iter().map(|c| &big[c.name.clone()]).collect();
    assert_eq!(
        names,
        vec![b"d32".as_slice(), b"ip6".as_slice(), b"nd32".as_slice()]
    );
    assert_eq!(&big[cols[0].ch_type.clone()], b"Date32");
    assert_eq!(&big[cols[1].ch_type.clone()], b"IPv6");
    assert_eq!(&big[cols[2].ch_type.clone()], b"Nullable(Date32)");
    assert_eq!(cols[0].data_range().len(), 6 * 4);
    assert_eq!(cols[1].data_range().len(), 6 * 16);
    assert_eq!(cols[2].data_range().len(), 6 + 6 * 4);
    assert_eq!(cols[2].data_range().end, big.len());

    // Режем на три мини-пакета с разным порядком шапок и собираем обратно в два прохода: по половинам и целиком.
    let ranges = [(0u64, 2u64), (2, 4), (4, 6)];
    let orders = [vec![2usize, 0, 1], vec![1, 2, 0], vec![0, 2, 1]];
    let mut minis = Vec::new();
    for i in 0..3 {
        let (r0, r1) = ranges[i];
        let pkt = make_mini_packet(&big, &big_scan, &orders[i], r0, r1);
        let ms = scan_native(&pkt).unwrap();
        assert_eq!(ms.disposition, NativeDisposition::Coalesce);
        assert_eq!(ms.total_rows, r1 - r0);
        minis.push((pkt, ms));
    }

    let assemble = |parts: &[(Vec<u8>, NativeScanResult)]| -> Bytes {
        let total_rows: u64 = parts.iter().map(|(_, s)| s.total_rows).sum();
        let mut inputs = Vec::new();
        for c in 0..3 {
            let header = &parts[0].0[parts[0].1.blocks[0].columns[c].header.clone()];
            let mut segments = Vec::new();
            for (pkt, ms) in parts {
                for blk in &ms.blocks {
                    segments.push(NativeDataRef {
                        buf: pkt.as_slice(),
                        span: &blk.columns[c].span,
                    });
                }
            }
            inputs.push(NativeColumnInput { header, segments });
        }
        build_native_block(total_rows, &inputs).unwrap()
    };

    let built_all = assemble(&minis);
    assert_eq!(
        built_all.as_ref(),
        big.as_slice(),
        "побайтовое равенство Date32/IPv6/Nullable(Date32) эталону CH"
    );

    // Два отдельных пакета с переставленной шапкой тоже дают валидный склеенный блок (никакого unsupported_type).
    let two_packets: Vec<(Vec<u8>, NativeScanResult)> = vec![
        (minis[0].0.clone(), scan_native(&minis[0].0).unwrap()),
        (minis[2].0.clone(), scan_native(&minis[2].0).unwrap()),
    ];
    assert!(
        two_packets
            .iter()
            .all(|(_, s)| s.disposition == NativeDisposition::Coalesce)
    );
    let pair_built = assemble(&two_packets);
    let pair_scan = scan_native(&pair_built).unwrap();
    assert_eq!(pair_scan.total_rows, 4);
    assert_eq!(pair_scan.disposition, NativeDisposition::Coalesce);
}

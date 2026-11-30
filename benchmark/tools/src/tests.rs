use super::{h, sha256, shapes};
use arrow_array::{Array, UInt64Array};

/// The cross-gem checksum can only tell a u64 read as int64 from a
/// correct read where the top bit is set, and every value has to stay a
/// Bignum in Ruby so that the shape costs what it did.
#[test]
fn the_numeric_u64_column_crosses_the_sign_bit() {
    let numeric = shapes::catalog()
        .into_iter()
        .find(|shape| shape.name == "numeric")
        .expect("the numeric shape");
    let cell = |row: u64| {
        let batch = numeric.chunk(row, row + 1);
        let index = batch.schema().index_of("u64").expect("the u64 column");
        let column = batch.column(index);
        let values = column
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("a UInt64 column");
        values.value(0)
    };
    assert_eq!(cell(0), (1 << 63) - 1_000_000);
    assert_eq!(cell(999_999), (1 << 63) - 1);
    assert_eq!(cell(1_000_000), 1 << 63);
    assert_eq!(cell(numeric.rows - 1), (1 << 63) + 999_999);
    assert!(cell(0) > 1 << 62, "above the last Fixnum");
}

/// Reference values from the Ruby port in the doc comment of `h`.
#[test]
fn h_matches_its_ruby_port() {
    assert_eq!(h(0, 0), 16_294_208_416_658_607_535);
    assert_eq!(h(3, 12_345), 3_248_800_117_070_709_450);
    assert_eq!(h(4, 1_999_999), 7_572_652_062_918_640_123);
    assert_eq!(h(20, 7), 12_443_559_672_962_333_743);
    // The null count the 20% shape must show in its `name` column.
    assert_eq!(
        (0..2_000_000u64).filter(|i| h(3, *i) % 100 < 20).count(),
        399_187
    );
}

/// Reference values from the Ruby port, `Bench::WriteData.scatter`.
#[test]
fn scatter_matches_its_ruby_port() {
    assert_eq!(shapes::scatter(0, 0), 3_105_442_829);
    assert_eq!(shapes::scatter(1, 0), 470_346_627);
    assert_eq!(shapes::scatter(3, 12_345), 3_809_107_102);
    assert_eq!(shapes::scatter(5, 499_999), 2_232_315_812);
    // Spread enough that a month of payments has no two amounts in a row.
    let amounts: Vec<u64> = (0..1000)
        .map(|i| shapes::scatter(3, i) % 5_000_000)
        .collect();
    assert!(amounts.windows(2).all(|pair| pair[0] != pair[1]));
}

#[test]
fn sha256_matches_the_published_vectors() {
    assert_eq!(
        sha256::hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        sha256::hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        sha256::hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
}

#[test]
fn sha256_is_the_same_in_one_piece_or_many() {
    let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
    let mut hasher = sha256::Sha256::new();
    for piece in data.chunks(7) {
        hasher.update(piece);
    }
    assert_eq!(hasher.finish_hex(), sha256::hex(&data));
}

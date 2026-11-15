//! Perkalian USD yang eksak lalu dibulatkan sekali ke 8 desimal (half-even).
//!
//! Kenapa tidak cukup `Decimal * Decimal`: hasil antara bisa melebihi 28 digit dan
//! dibulatkan diam-diam, sehingga berbeda dengan oracle Python. Di sini hitungan
//! dilakukan sebagai pecahan BigInt, jadi tidak ada pembulatan sampai langkah terakhir.

use num_bigint::BigInt;
use rust_decimal::Decimal;

use crate::USD_DECIMAL_PLACES;

/// Ubah Decimal menjadi pecahan eksak: 1.25 -> (125, 100).
fn to_fraction(value: Decimal) -> (BigInt, BigInt) {
    let numerator = BigInt::from(value.mantissa());
    let denominator = BigInt::from(10).pow(value.scale());
    (numerator, denominator)
}

/// Bulatkan numerator/denominator ke 8 desimal, half-even (tepat di tengah -> ke angka genap).
/// `None` kalau hasilnya terlalu besar untuk Decimal.
fn round_to_usd(numerator: BigInt, denominator: BigInt) -> Option<Decimal> {
    let scaled_numerator = numerator * BigInt::from(10).pow(USD_DECIMAL_PLACES);
    let quotient = &scaled_numerator / &denominator;
    let remainder = &scaled_numerator % &denominator;
    let twice_remainder = 2 * &remainder;

    let is_below_half = twice_remainder < denominator;
    let is_exact_half_on_even = twice_remainder == denominator && &quotient % 2 == BigInt::ZERO;
    let rounded = if is_below_half || is_exact_half_on_even {
        quotient
    } else {
        quotient + 1
    };

    let mantissa = i128::try_from(rounded).ok()?;
    Decimal::try_from_i128_with_scale(mantissa, USD_DECIMAL_PLACES).ok()
}

/// `first x second`, dibulatkan ke 8 desimal. Dipakai untuk amount = quantity x price.
pub(crate) fn multiply_usd(first: Decimal, second: Decimal) -> Option<Decimal> {
    let (first_numerator, first_denominator) = to_fraction(first);
    let (second_numerator, second_denominator) = to_fraction(second);
    round_to_usd(
        first_numerator * second_numerator,
        first_denominator * second_denominator,
    )
}

/// `value x multiplier / divisor`, dibulatkan ke 8 desimal.
/// Dipakai untuk cost yang dilepas saat SELL = cost x quantity_jual / quantity_dipegang.
pub(crate) fn multiply_divide_usd(
    value: Decimal,
    multiplier: Decimal,
    divisor: Decimal,
) -> Option<Decimal> {
    let (value_numerator, value_denominator) = to_fraction(value);
    let (multiplier_numerator, multiplier_denominator) = to_fraction(multiplier);
    let (divisor_numerator, divisor_denominator) = to_fraction(divisor);
    round_to_usd(
        value_numerator * multiplier_numerator * divisor_denominator,
        value_denominator * multiplier_denominator * divisor_numerator,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    #[test]
    fn exact_half_after_odd_digit_rounds_up() {
        assert_eq!(
            multiply_usd(decimal("0.00000003"), decimal("0.5")),
            Some(decimal("0.00000002"))
        );
    }

    #[test]
    fn exact_half_after_even_digit_stays() {
        assert_eq!(
            multiply_usd(decimal("0.00000001"), decimal("0.5")),
            Some(decimal("0"))
        );
    }

    #[test]
    fn fixture_values_do_not_overflow() {
        assert_eq!(
            multiply_usd(decimal("143.213956000000000000"), decimal("4.65270000")),
            Some(decimal("666.33157308"))
        );
    }

    #[test]
    fn rounds_only_once_at_the_end() {
        assert_eq!(
            multiply_usd(decimal("0.123456789"), decimal("100")),
            Some(decimal("12.34567890"))
        );
    }

    #[test]
    fn repeating_division_is_rounded() {
        assert_eq!(
            multiply_divide_usd(decimal("20"), decimal("1"), decimal("3")),
            Some(decimal("6.66666667"))
        );
    }

    #[test]
    fn division_exact_half_after_even_digit_stays() {
        assert_eq!(
            multiply_divide_usd(decimal("0.00000001"), decimal("1"), decimal("2")),
            Some(decimal("0"))
        );
    }
}

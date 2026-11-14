use crate::USD_PLACES;
use num_bigint::BigInt;
use rust_decimal::Decimal;

fn fraction(d: Decimal) -> (BigInt, BigInt){
    let pembilang = BigInt::from(d.mantissa());
    let penyebut = BigInt::from(10).pow(d.scale());
    (pembilang, penyebut)
}

pub fn round_usd(num: BigInt, den: BigInt) -> Option<Decimal>{
    let num = num * BigInt::from(10).pow(USD_PLACES);
    let q = &num / &den;
    let r = &num % &den;
    let dua_r = 2 * &r;
    let bulat = if dua_r < den {q}
     else if dua_r > den {q + 1} else { if &q%2 == BigInt::ZERO {q} else { q + 1 }};
    let angka = i128::try_from(bulat).ok()?;
    let hasil = Decimal::try_from_i128_with_scale(angka, USD_PLACES).ok()?;
    Some(hasil)
}

pub(crate) fn mul_usd(a : Decimal, b : Decimal) -> Option<Decimal>{
    let (num_a, den_a)= fraction(a);
    let (num_b, den_b) = fraction(b);
    let pembilang = num_a * num_b;
    let penyebut = den_a* den_b;
    round_usd(pembilang, penyebut)
}

pub(crate) fn mul_div_usd(a: Decimal, b : Decimal, c:Decimal) -> Option<Decimal>{
    let (num_a, den_a)= fraction(a);
    let (num_b, den_b) = fraction(b);
    let (num_c, den_c) = fraction(c);
    let pembilang = num_a * num_b * den_c;
    let penyebut = den_a * den_b * num_c;
    round_usd(pembilang, penyebut)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s:&str) -> Decimal {
        s.parse().unwrap()
    }

    #[test]
    fn tengah_ganjil_naik() {
        assert_eq!(mul_usd(d("0.00000003"), d("0.5")),
         Some(d("0.00000002")));
    }

    #[test]
    fn tengah_genap_tetap(){
        assert_eq!(mul_usd(d("0.00000001"), d("0.5")),
        Some(d("0")));
    }

    #[test]
    fn angka_fixture_tidak_overflow(){
        assert_eq!(mul_usd(d("143.213956000000000000"), d("4.65270000")),
        Some(d("666.33157308")));
    }

    #[test]
    fn bulatkan_sekali_di_akhir(){
        assert_eq!(mul_usd(d("0.123456789"), d("100")),
    Some(d("12.34567890")));
    }

    #[test]
    fn bagi_berulang(){
        assert_eq!(mul_div_usd(d("20"), d("1"), d("3")), Some(d("6.66666667")));
    }

    #[test]
    fn bagi_tengah_genap(){
        assert_eq!(mul_div_usd(d("0.00000001"), d("1"), d("2")), Some(d("0")));
    }
}
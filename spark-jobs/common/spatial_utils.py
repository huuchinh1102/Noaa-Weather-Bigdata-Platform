"""Geohash and stable NOAA FIPS-to-macro-region helpers."""

from __future__ import annotations

from pyspark.sql import Column, functions as F, types as T

_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def encode_geohash(latitude: float | None, longitude: float | None, precision: int = 4):
    if latitude is None or longitude is None:
        return None
    lat_range, lon_range = [-90.0, 90.0], [-180.0, 180.0]
    bits, bit, value, even = [], 0, 0, True
    while len(bits) < precision:
        interval = lon_range if even else lat_range
        coordinate = longitude if even else latitude
        midpoint = (interval[0] + interval[1]) / 2
        if coordinate >= midpoint:
            value = (value << 1) | 1
            interval[0] = midpoint
        else:
            value <<= 1
            interval[1] = midpoint
        even = not even
        bit += 1
        if bit == 5:
            bits.append(_BASE32[value])
            bit, value = 0, 0
    return "".join(bits)


def geohash_4(latitude: Column, longitude: Column) -> Column:
    # Keep the worker function self-contained so Spark can serialize it by
    # value; executors do not need the repository's ``common`` package on
    # PYTHONPATH merely to evaluate this UDF.
    def encode_on_worker(lat, lon):
        if lat is None or lon is None:
            return None
        alphabet = "0123456789bcdefghjkmnpqrstuvwxyz"
        lat_range, lon_range = [-90.0, 90.0], [-180.0, 180.0]
        result, bit, value, even = [], 0, 0, True
        while len(result) < 4:
            interval = lon_range if even else lat_range
            coordinate = lon if even else lat
            midpoint = (interval[0] + interval[1]) / 2
            if coordinate >= midpoint:
                value = (value << 1) | 1
                interval[0] = midpoint
            else:
                value <<= 1
                interval[1] = midpoint
            even = not even
            bit += 1
            if bit == 5:
                result.append(alphabet[value])
                bit, value = 0, 0
        return "".join(result)

    return F.udf(encode_on_worker, T.StringType())(latitude, longitude)


# FIPS country codes used by isd-history.csv. Coordinate fallback covers old,
# exceptional and mobile-station codes without silently discarding stations.
REGION_CODES = {
    "NA": {"US", "CA", "MX", "BF", "BH", "BD", "BB", "CS", "CU", "DR", "ES", "GT", "HA", "HO", "JM", "NU", "PM", "RQ", "SC", "TD", "UC", "VC"},
    "SA": {"AR", "BL", "BR", "CI", "CO", "EC", "FG", "GY", "NS", "PA", "PE", "SU", "UY", "VE"},
    "EU": {"AL", "AU", "BE", "BK", "BO", "BU", "CY", "DA", "EI", "EN", "EZ", "FI", "FR", "GM", "GR", "HR", "HU", "IC", "IT", "KV", "LG", "LH", "LO", "LS", "LU", "MD", "MK", "MT", "NL", "NO", "PL", "PO", "RI", "RO", "SI", "SP", "SV", "SW", "SZ", "UK", "UP"},
    "AS": {"AF", "AJ", "AM", "BA", "BG", "BM", "BT", "BX", "CB", "CE", "CH", "GG", "HK", "ID", "IN", "IR", "IS", "IZ", "JA", "JO", "KG", "KN", "KS", "KU", "KZ", "LA", "LE", "MG", "MU", "MV", "MY", "NP", "PK", "QA", "RS", "SA", "SN", "SY", "TH", "TI", "TU", "TX", "UZ", "VM", "YM"},
    "AF": {"AG", "AO", "BC", "BN", "BY", "CD", "CF", "CG", "CM", "CN", "CT", "CV", "DJ", "EG", "EK", "ER", "ET", "GB", "GH", "GV", "IV", "KE", "LI", "LY", "MA", "MI", "MO", "MP", "MR", "NG", "NI", "PU", "RW", "SE", "SF", "SG", "SL", "SO", "SU", "TO", "TP", "TS", "TZ", "UG", "UV", "WA", "WZ", "ZA", "ZI"},
    "OC": {"AS", "AQ", "BP", "CK", "FJ", "FM", "FP", "GQ", "KR", "NE", "NH", "NR", "NZ", "PP", "PS", "RM", "TL", "TN", "TV", "WF", "WS"},
    "AN": {"AY"},
}


def region_for(country_code: Column, latitude: Column, longitude: Column) -> Column:
    country_code = F.col(country_code) if isinstance(country_code, str) else country_code
    latitude = F.col(latitude) if isinstance(latitude, str) else latitude
    longitude = F.col(longitude) if isinstance(longitude, str) else longitude
    code = F.upper(F.trim(country_code))
    result = None
    for region, codes in REGION_CODES.items():
        condition = code.isin(sorted(codes))
        result = F.when(condition, F.lit(region)) if result is None else result.when(condition, F.lit(region))
    # Coarse geographic fallback. Country codes always take precedence.
    return (
        result.when(latitude <= -60, F.lit("AN"))
        .when((longitude >= -170) & (longitude <= -20) & (latitude >= 7), F.lit("NA"))
        .when((longitude >= -90) & (longitude <= -30) & (latitude < 15), F.lit("SA"))
        .when((longitude >= -25) & (longitude <= 45) & (latitude >= 35), F.lit("EU"))
        .when((longitude >= -20) & (longitude <= 55) & (latitude < 35), F.lit("AF"))
        .when((longitude >= 25) & (longitude <= 180) & (latitude >= -10), F.lit("AS"))
        .when((longitude >= 110) & (latitude < -10), F.lit("OC"))
        .otherwise(F.lit("OTHER"))
    )

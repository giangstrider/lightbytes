#include "lb/recon/compat.hpp"
#include <cstdint>


namespace lb::recon {
namespace {

using K = LogicalKind;

bool is_int(K k) { return k == K::int16 || k == K::int32 || k == K::int64; }
bool is_float(K k) { return k == K::float32 || k == K::float64; }

int int_rank(K k) {
  switch (k) {
    case K::int16: return 1;
    case K::int32: return 2;
    case K::int64: return 3;
    default: return 0;
  }
}

// Decimal digits an integer kind needs, so a decimal can be checked for fit.
int int_digits(K k) {
  switch (k) {
    case K::int16: return 5;   // 32767
    case K::int32: return 10;  // 2147483647
    case K::int64: return 19;  // 9223372036854775807
    default: return 0;
  }
}

// Widest canonical text a kind renders to, for the narrowing check on a string
// destination. Approximate on purpose — it only has to catch varchar(10) holding
// a uuid, not to be a tight bound.
int text_width(K k) {
  switch (k) {
    case K::boolean: return 1;
    case K::int16: return 6;
    case K::int32: return 11;
    case K::int64: return 20;
    case K::float32: return 16;
    case K::float64: return 24;
    case K::uuid: return 36;
    case K::date: return 10;
    case K::time: return 15;
    case K::timestamp:
    case K::timestamptz: return 26;
    default: return 0;  // unknown: never claims narrowing
  }
}

// Whether a kind's canonical text (§17.4) is something a string column could be
// compared against. This is where "the values survive" and "we can check that
// they survived" come apart.
Comparability text_comparability(K k) {
  switch (k) {
    // Rendered by rule on one side and stored as text on the other: equal only
    // after the same normalisation is applied to both.
    case K::int16:
    case K::int32:
    case K::int64:
    case K::decimal:
    case K::date:
    case K::time:
    case K::timestamp:
    case K::uuid: return Comparability::normalized;

    case K::float32:
    case K::float64: return Comparability::approximate;

    // A boolean's text is 't', 'true', '1' or 'TRUE' depending on who wrote it,
    // and nothing in the schema says which. Binary renders as hex on one side
    // and raw bytes on the other. An instant needs a zone the text does not carry.
    case K::boolean:
    case K::binary:
    case K::timestamptz:
    case K::interval:
    case K::json:
    case K::source_native:
    case K::string: return Comparability::not_comparable;
  }
  return Comparability::not_comparable;
}

bool unconstrained(const LogicalType& t) { return t.precision == 0 && t.scale == 0; }

Interchange decimal_fit(const LogicalType& l, const LogicalType& r) {
  if (unconstrained(r)) return unconstrained(l) ? Interchange::identical : Interchange::widening;
  // A left side with no declared bound could hold anything, so a bounded right
  // cannot be shown to accept it.
  if (unconstrained(l)) return Interchange::narrowing;
  const std::int32_t l_int = l.precision - l.scale;
  const std::int32_t r_int = r.precision - r.scale;
  if (r.scale >= l.scale && r_int >= l_int) {
    return (r.scale == l.scale && r_int == l_int) ? Interchange::identical : Interchange::widening;
  }
  return Interchange::narrowing;
}

TypeVerdict same_kind(const TypeRef& l, const TypeRef& r) {
  const K k = l.logical.kind;
  switch (k) {
    case K::boolean:
    case K::date:
    case K::uuid:
    case K::binary:
      return {Interchange::identical, Comparability::exact, ""};

    case K::int16:
    case K::int32:
    case K::int64:
      return {Interchange::identical, Comparability::exact, ""};

    case K::float32:
    case K::float64:
      return {Interchange::identical, Comparability::approximate,
              "floating point: compared only within --float-tolerance, never exactly"};

    case K::decimal:
      // `normalized` and not `exact` because three engines render the same
      // number three ways: Postgres numeric keeps the declared scale (10.50),
      // MySQL's CAST(d AS CHAR) pads to it, and ClickHouse's toString keeps it
      // too. The canonical form trims, so the comparison depends on that trim.
      return {decimal_fit(l.logical, r.logical), Comparability::normalized,
              "trailing zeros are trimmed before comparison"};

    case K::string: {
      // precision = maximum characters, 0 = unbounded.
      const auto lp = l.logical.precision, rp = r.logical.precision;
      Interchange ic;
      if (rp == 0) {
        ic = (lp == 0) ? Interchange::identical : Interchange::widening;
      } else if (lp == 0) {
        ic = Interchange::narrowing;
      } else {
        ic = (rp == lp) ? Interchange::identical
                        : (rp > lp ? Interchange::widening : Interchange::narrowing);
      }
      return {ic, Comparability::exact, ""};
    }

    case K::time:
    case K::timestamp:
    case K::timestamptz: {
      // precision = fractional-second digits. Reading this from a MySQL column's
      // NUMERIC_SCALE gives 0 for every temporal type; it lives in
      // DATETIME_PRECISION, which is a bug this project has already paid for once.
      const auto lp = l.logical.precision, rp = r.logical.precision;
      const Interchange ic = (rp == lp) ? Interchange::identical
                                        : (rp > lp ? Interchange::widening : Interchange::narrowing);
      return {ic, Comparability::normalized,
              ic == Interchange::narrowing
                  ? "fractional seconds are truncated by the destination"
                  : "the fractional part is trimmed of trailing zeros before comparison"};
    }

    case K::interval:
      if (l.engine == r.engine) {
        return {Interchange::identical, Comparability::normalized, ""};
      }
      return {Interchange::identical, Comparability::not_comparable,
              "interval text is family-specific: MySQL TIME is a signed duration, "
              "Postgres interval carries months and days that no duration can express"};

    case K::json:
    case K::source_native:
      break;  // handled before this function is reached
  }
  return {Interchange::identical, Comparability::not_comparable, ""};
}

TypeVerdict to_string_dest(const TypeRef& l, const TypeRef& r) {
  const K lk = l.logical.kind;
  const int need = text_width(lk);
  const bool fits = r.logical.precision == 0 || need == 0 || r.logical.precision >= need;
  const Comparability c = text_comparability(lk);
  std::string note = "stored as text: sortability and indexability change";
  if (!fits) {
    note = "the text rendering needs about " + std::to_string(need) +
           " characters and the destination allows " + std::to_string(r.logical.precision);
  } else if (c == Comparability::not_comparable) {
    note = "no canonical text rendering both sides can be held to";
  } else if (lk == K::uuid) {
    note = "the text side is lower-cased before comparison";
  }
  return {fits ? Interchange::representational : Interchange::narrowing, c, std::move(note)};
}

TypeVerdict cross_kind(const TypeRef& l, const TypeRef& r) {
  const K lk = l.logical.kind, rk = r.logical.kind;

  if (is_int(lk) && is_int(rk)) {
    return {int_rank(rk) >= int_rank(lk) ? Interchange::widening : Interchange::narrowing,
            Comparability::exact, ""};
  }

  if (is_float(lk) && is_float(rk)) {
    return {rk == K::float64 ? Interchange::widening : Interchange::narrowing,
            Comparability::approximate,
            rk == K::float64 ? "" : "double precision does not fit in single"};
  }

  if (is_int(lk) && rk == K::decimal) {
    const bool fits =
        unconstrained(r.logical) || (r.logical.precision - r.logical.scale) >= int_digits(lk);
    return {fits ? Interchange::widening : Interchange::narrowing, Comparability::normalized,
            fits ? "" : "the decimal has too few integral digits for this integer's range"};
  }
  if (lk == K::decimal && is_int(rk)) {
    if (l.logical.scale > 0) {
      return {Interchange::narrowing, Comparability::normalized, "the fractional part is lost"};
    }
    const bool fits = !unconstrained(l.logical) && l.logical.precision <= int_digits(rk);
    return {fits ? Interchange::widening : Interchange::narrowing, Comparability::normalized,
            fits ? "" : "the integer cannot hold every value the decimal declares"};
  }

  if ((is_int(lk) || lk == K::decimal) && is_float(rk)) {
    // int16 and int32 are exactly representable in a double; int64 is not above
    // 2^53, and a decimal essentially never is.
    const bool lossless = rk == K::float64 && (lk == K::int16 || lk == K::int32);
    return {lossless ? Interchange::widening : Interchange::approximating,
            Comparability::approximate,
            lossless ? "every value is exactly representable, but the comparison is still "
                       "a float comparison"
                     : "silently rounds: every value is accepted and most are changed"};
  }
  if (is_float(lk) && (is_int(rk) || rk == K::decimal)) {
    return {Interchange::narrowing, Comparability::approximate,
            "the fractional part is rounded or lost"};
  }

  if (lk == K::boolean && is_int(rk)) {
    return {Interchange::widening, Comparability::exact, ""};
  }
  if (is_int(lk) && rk == K::boolean) {
    return {Interchange::narrowing, Comparability::exact, "only 0 and 1 survive"};
  }

  if (lk == K::date && rk == K::timestamp) {
    return {Interchange::widening, Comparability::normalized,
            "the date is compared as midnight"};
  }
  if (lk == K::date && rk == K::timestamptz) {
    return {Interchange::representational, Comparability::not_comparable,
            "an instant assumes a zone the date does not carry"};
  }
  if ((lk == K::timestamp || lk == K::timestamptz) && rk == K::date) {
    return {Interchange::narrowing, Comparability::normalized, "the time of day is lost"};
  }
  if (lk == K::timestamptz && rk == K::timestamp) {
    return {Interchange::narrowing, Comparability::not_comparable,
            "the zone is dropped; a wall clock cannot be compared against an instant"};
  }
  if (lk == K::timestamp && rk == K::timestamptz) {
    return {Interchange::representational, Comparability::not_comparable,
            "an unstated zone is assumed; the two agree only if that zone is UTC"};
  }

  // MySQL's TIME decodes to interval, because it is a signed duration spanning
  // -838:59:59 to 838:59:59 and Postgres `time` rejects both the sign and
  // anything past 24 hours.
  if ((lk == K::time && rk == K::interval) || (lk == K::interval && rk == K::time)) {
    return {Interchange::representational, Comparability::not_comparable,
            "MySQL TIME is a signed duration, not a time of day"};
  }

  if (rk == K::string) return to_string_dest(l, r);

  if (lk == K::string) {
    return {Interchange::narrowing, text_comparability(rk),
            "every row's text must parse as the destination type, which the schema "
            "cannot promise"};
  }

  return {Interchange::incompatible, Comparability::not_comparable, ""};
}

}  // namespace

std::string_view to_string(Interchange v) {
  switch (v) {
    case Interchange::identical: return "identical";
    case Interchange::widening: return "widening";
    case Interchange::representational: return "representational";
    case Interchange::approximating: return "approximating";
    case Interchange::narrowing: return "narrowing";
    case Interchange::incompatible: return "incompatible";
    case Interchange::missing_right: return "missing-right";
    case Interchange::missing_left: return "missing-left";
  }
  return "?";
}

std::string_view to_string(Comparability v) {
  switch (v) {
    case Comparability::exact: return "exact";
    case Comparability::normalized: return "normalized";
    case Comparability::approximate: return "approximate";
    case Comparability::not_comparable: return "not-comparable";
  }
  return "?";
}

bool is_lossy(Interchange v) {
  switch (v) {
    case Interchange::identical:
    case Interchange::widening:
    case Interchange::representational: return false;
    case Interchange::approximating:
    case Interchange::narrowing:
    case Interchange::incompatible:
    case Interchange::missing_right:
    case Interchange::missing_left: return true;
  }
  return true;
}

TypeVerdict classify(const TypeRef& l, const TypeRef& r) {
  const K lk = l.logical.kind, rk = r.logical.kind;

  // JSON first, because it never takes the same-type shortcut on its own terms.
  // Object key order and whitespace are preserved nowhere, so text comparison is
  // meaningless — with one real exception: Postgres `jsonb` stores a canonical
  // form (keys sorted, whitespace normalised), so two jsonb columns do compare.
  if (lk == K::json || rk == K::json) {
    const bool both_json = lk == K::json && rk == K::json;
    const bool canonical_pair = both_json && l.native == "jsonb" && r.native == "jsonb" &&
                                l.engine == EndpointKind::postgres &&
                                r.engine == EndpointKind::postgres;
    if (canonical_pair) return {Interchange::identical, Comparability::exact, ""};
    if (both_json) {
      return {Interchange::identical, Comparability::not_comparable,
              "JSON text is not canonical: object key order and whitespace are not "
              "preserved. --json-mode text compares it raw"};
    }
    if (rk == K::string) return to_string_dest(l, r);
    if (lk == K::string) {
      return {Interchange::representational, Comparability::not_comparable,
              "JSON text is not canonical"};
    }
    return {Interchange::incompatible, Comparability::not_comparable, ""};
  }

  // Extension and user-defined types. Nothing portable can be said about them,
  // so nothing is: they compare only against the identical declaration on the
  // identical engine, and even then only as that engine's own text.
  if (lk == K::source_native || rk == K::source_native) {
    if (lk == rk && l.engine == r.engine && !l.native.empty() && l.native == r.native) {
      return {Interchange::identical, Comparability::normalized,
              "compared as " + std::string(to_string(l.engine)) + "'s own text for " +
                  std::string(l.native) + "; a type whose text is unordered (hstore, a "
                  "set) can render two equal values differently"};
    }
    if (rk == K::string || lk == K::string) {
      return {Interchange::representational, Comparability::not_comparable,
              "no portable mapping for a user-defined type"};
    }
    return {Interchange::incompatible, Comparability::not_comparable,
            "no portable mapping for a user-defined type"};
  }

  // Same engine, same declared type: there is nothing for two engines to
  // disagree about, whatever the logical kind says. This is the Pg->Pg argument
  // generalised — the Postgres sink renders DDL from the source's own OID for
  // exactly this reason.
  if (l.engine == r.engine && !l.native.empty() && l.native == r.native) {
    return {Interchange::identical,
            is_float(lk) ? Comparability::approximate : Comparability::exact, ""};
  }

  if (lk == rk) return same_kind(l, r);
  return cross_kind(l, r);
}

}  // namespace lb::recon

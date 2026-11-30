//! GEO commands, ported from Redis 7.2 (`geo.c`, `geohash.c`,
//! `geohash_helper.c`) so that scores, distances, search areas and result
//! ordering match Redis exactly.

use super::registry::CommandContext;
use crate::protocol::RespValue;
use crate::storage::RedisObject;
use crate::storage::types::{ScoreKey, SortedSetData};
use bytes::Bytes;

// ---------------------------------------------------------------------------
// geohash.c
// ---------------------------------------------------------------------------

const GEO_STEP_MAX: u8 = 26;
const GEO_LAT_MIN: f64 = -85.05112878;
const GEO_LAT_MAX: f64 = 85.05112878;
const GEO_LONG_MIN: f64 = -180.0;
const GEO_LONG_MAX: f64 = 180.0;

const D_R: f64 = std::f64::consts::PI / 180.0;
const EARTH_RADIUS_IN_METERS: f64 = 6372797.560856;
const MERCATOR_MAX: f64 = 20037726.37;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct HashBits {
    bits: u64,
    step: u8,
}

impl HashBits {
    fn is_zero(&self) -> bool {
        self.bits == 0 && self.step == 0
    }
}

#[derive(Debug, Clone, Copy)]
struct Range {
    min: f64,
    max: f64,
}

const WGS84_LONG: Range = Range {
    min: GEO_LONG_MIN,
    max: GEO_LONG_MAX,
};
const WGS84_LAT: Range = Range {
    min: GEO_LAT_MIN,
    max: GEO_LAT_MAX,
};

#[derive(Debug, Clone, Copy)]
struct Area {
    longitude: Range,
    latitude: Range,
}

fn interleave64(xlo: u32, ylo: u32) -> u64 {
    const B: [u64; 5] = [
        0x5555555555555555,
        0x3333333333333333,
        0x0F0F0F0F0F0F0F0F,
        0x00FF00FF00FF00FF,
        0x0000FFFF0000FFFF,
    ];
    const S: [u32; 5] = [1, 2, 4, 8, 16];
    let mut x = xlo as u64;
    let mut y = ylo as u64;
    for k in (0..5).rev() {
        x = (x | (x << S[k])) & B[k];
        y = (y | (y << S[k])) & B[k];
    }
    x | (y << 1)
}

fn deinterleave64(interleaved: u64) -> u64 {
    const B: [u64; 6] = [
        0x5555555555555555,
        0x3333333333333333,
        0x0F0F0F0F0F0F0F0F,
        0x00FF00FF00FF00FF,
        0x0000FFFF0000FFFF,
        0x00000000FFFFFFFF,
    ];
    const S: [u32; 6] = [0, 1, 2, 4, 8, 16];
    let mut x = interleaved;
    let mut y = interleaved >> 1;
    for k in 0..6 {
        x = (x | (x >> S[k])) & B[k];
        y = (y | (y >> S[k])) & B[k];
    }
    x | (y << 32)
}

/// `geohashEncode`: `None` when the coordinates are outside the ranges.
fn geohash_encode(
    long_range: Range,
    lat_range: Range,
    longitude: f64,
    latitude: f64,
    step: u8,
) -> Option<HashBits> {
    if step > 32 || step == 0 {
        return None;
    }
    if !(GEO_LONG_MIN..=GEO_LONG_MAX).contains(&longitude)
        || !(GEO_LAT_MIN..=GEO_LAT_MAX).contains(&latitude)
    {
        return None;
    }
    if latitude < lat_range.min
        || latitude > lat_range.max
        || longitude < long_range.min
        || longitude > long_range.max
    {
        return None;
    }
    let mut lat_offset = (latitude - lat_range.min) / (lat_range.max - lat_range.min);
    let mut long_offset = (longitude - long_range.min) / (long_range.max - long_range.min);
    lat_offset *= (1u64 << step) as f64;
    long_offset *= (1u64 << step) as f64;
    Some(HashBits {
        bits: interleave64(lat_offset as u32, long_offset as u32),
        step,
    })
}

fn geohash_encode_wgs84(longitude: f64, latitude: f64, step: u8) -> Option<HashBits> {
    geohash_encode(WGS84_LONG, WGS84_LAT, longitude, latitude, step)
}

/// `geohashDecode` with the WGS84 ranges.
fn geohash_decode(hash: HashBits) -> Option<Area> {
    if hash.is_zero() {
        return None;
    }
    let step = hash.step;
    let hash_sep = deinterleave64(hash.bits);
    let lat_scale = WGS84_LAT.max - WGS84_LAT.min;
    let long_scale = WGS84_LONG.max - WGS84_LONG.min;
    let ilato = hash_sep as u32 as u64;
    let ilono = (hash_sep >> 32) as u32 as u64;
    let div = (1u64 << step) as f64;
    Some(Area {
        latitude: Range {
            min: WGS84_LAT.min + (ilato as f64 / div) * lat_scale,
            max: WGS84_LAT.min + ((ilato + 1) as f64 / div) * lat_scale,
        },
        longitude: Range {
            min: WGS84_LONG.min + (ilono as f64 / div) * long_scale,
            max: WGS84_LONG.min + ((ilono + 1) as f64 / div) * long_scale,
        },
    })
}

fn geohash_decode_to_lonlat(hash: HashBits) -> Option<[f64; 2]> {
    let area = geohash_decode(hash)?;
    let lon = ((area.longitude.min + area.longitude.max) / 2.0).clamp(GEO_LONG_MIN, GEO_LONG_MAX);
    let lat = ((area.latitude.min + area.latitude.max) / 2.0).clamp(GEO_LAT_MIN, GEO_LAT_MAX);
    Some([lon, lat])
}

fn geohash_move_x(hash: &mut HashBits, d: i8) {
    if d == 0 {
        return;
    }
    let mut x = hash.bits & 0xaaaaaaaaaaaaaaaa;
    let y = hash.bits & 0x5555555555555555;
    let zz = 0x5555555555555555u64 >> (64 - hash.step as u32 * 2);
    if d > 0 {
        x = x.wrapping_add(zz + 1);
    } else {
        x |= zz;
        x = x.wrapping_sub(zz + 1);
    }
    x &= 0xaaaaaaaaaaaaaaaau64 >> (64 - hash.step as u32 * 2);
    hash.bits = x | y;
}

fn geohash_move_y(hash: &mut HashBits, d: i8) {
    if d == 0 {
        return;
    }
    let x = hash.bits & 0xaaaaaaaaaaaaaaaa;
    let mut y = hash.bits & 0x5555555555555555;
    let zz = 0xaaaaaaaaaaaaaaaau64 >> (64 - hash.step as u32 * 2);
    if d > 0 {
        y = y.wrapping_add(zz + 1);
    } else {
        y |= zz;
        y = y.wrapping_sub(zz + 1);
    }
    y &= 0x5555555555555555u64 >> (64 - hash.step as u32 * 2);
    hash.bits = x | y;
}

fn moved(hash: HashBits, dx: i8, dy: i8) -> HashBits {
    let mut h = hash;
    geohash_move_x(&mut h, dx);
    geohash_move_y(&mut h, dy);
    h
}

/// Neighbors of `hash`, in the order Redis scans them after the center box:
/// north, south, east, west, north-east, north-west, south-east, south-west.
fn geohash_neighbors(hash: HashBits) -> [HashBits; 8] {
    [
        moved(hash, 0, 1),
        moved(hash, 0, -1),
        moved(hash, 1, 0),
        moved(hash, -1, 0),
        moved(hash, 1, 1),
        moved(hash, -1, 1),
        moved(hash, 1, -1),
        moved(hash, -1, -1),
    ]
}

// ---------------------------------------------------------------------------
// geohash_helper.c
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum ShapeKind {
    Circular {
        radius: f64,
    },
    Rectangle {
        width: f64,
        height: f64,
    },
    /// BYPOLYGON: vertices as [lon, lat]; the shape's center is the
    /// centroid (see `polygon_shape`).
    Polygon {
        points: Vec<[f64; 2]>,
    },
}

#[derive(Debug, Clone)]
struct Shape {
    xy: [f64; 2],
    /// Conversion factor from the unit to meters.
    conversion: f64,
    kind: ShapeKind,
}

fn deg_rad(ang: f64) -> f64 {
    ang * D_R
}

fn rad_deg(ang: f64) -> f64 {
    ang / D_R
}

fn estimate_steps_by_radius(mut range_meters: f64, lat: f64) -> u8 {
    if range_meters == 0.0 {
        return 26;
    }
    let mut step: i32 = 1;
    while range_meters < MERCATOR_MAX {
        range_meters *= 2.0;
        step += 1;
    }
    step -= 2;
    if !(-66.0..=66.0).contains(&lat) {
        step -= 1;
        if !(-80.0..=80.0).contains(&lat) {
            step -= 1;
        }
    }
    step.clamp(1, 26) as u8
}

/// The bounding box of polygon vertices: [min_lon, min_lat, max_lon, max_lat].
fn polygon_bounds(points: &[[f64; 2]]) -> [f64; 4] {
    let mut b = [GEO_LONG_MAX, GEO_LAT_MAX, GEO_LONG_MIN, GEO_LAT_MIN];
    for &[lon, lat] in points {
        b[0] = b[0].min(lon);
        b[1] = b[1].min(lat);
        b[2] = b[2].max(lon);
        b[3] = b[3].max(lat);
    }
    b
}

/// A BYPOLYGON shape centered on the vertices' centroid (computed on the
/// sphere, as in Valkey's geohashBoundingBox); a centroid at a pole falls
/// back to the center of the bounding box.
fn polygon_shape(points: Vec<[f64; 2]>) -> Shape {
    let (mut x, mut y, mut z) = (0.0f64, 0.0f64, 0.0f64);
    for &[lon, lat] in &points {
        let (lon, lat) = (deg_rad(lon), deg_rad(lat));
        x += lat.cos() * lon.cos();
        y += lat.cos() * lon.sin();
        z += lat.sin();
    }
    let mut xy = [
        rad_deg(y.atan2(x)),
        rad_deg(z.atan2((x * x + y * y).sqrt())),
    ];
    if xy[1] > GEO_LAT_MAX || xy[1] < GEO_LAT_MIN {
        let [min_lon, min_lat, max_lon, max_lat] = polygon_bounds(&points);
        xy = [(min_lon + max_lon) / 2.0, (min_lat + max_lat) / 2.0];
    }
    Shape {
        xy,
        conversion: 1.0,
        kind: ShapeKind::Polygon { points },
    }
}

/// `geohashBoundingBox`: [min_lon, min_lat, max_lon, max_lat].
fn bounding_box(shape: &Shape) -> [f64; 4] {
    let [longitude, latitude] = shape.xy;
    let (height, width) = match &shape.kind {
        ShapeKind::Circular { radius } => (shape.conversion * radius, shape.conversion * radius),
        ShapeKind::Rectangle { width, height } => (
            shape.conversion * height / 2.0,
            shape.conversion * width / 2.0,
        ),
        ShapeKind::Polygon { points } => return polygon_bounds(points),
    };
    let lat_delta = rad_deg(height / EARTH_RADIUS_IN_METERS);
    let long_delta_top =
        rad_deg(width / EARTH_RADIUS_IN_METERS / deg_rad(latitude + lat_delta).cos());
    let long_delta_bottom =
        rad_deg(width / EARTH_RADIUS_IN_METERS / deg_rad(latitude - lat_delta).cos());
    let southern = latitude < 0.0;
    [
        if southern {
            longitude - long_delta_bottom
        } else {
            longitude - long_delta_top
        },
        latitude - lat_delta,
        if southern {
            longitude + long_delta_bottom
        } else {
            longitude + long_delta_top
        },
        latitude + lat_delta,
    ]
}

/// `geohashCalculateAreasByShapeWGS84`: the center box followed by its eight
/// neighbors (zeroed when useless), in Redis's scan order.
fn calculate_areas(shape: &Shape) -> [HashBits; 9] {
    let [min_lon, min_lat, max_lon, max_lat] = bounding_box(shape);
    let [longitude, latitude] = shape.xy;
    let radius_meters = match &shape.kind {
        ShapeKind::Circular { radius } => *radius,
        ShapeKind::Rectangle { width, height } => {
            ((width / 2.0) * (width / 2.0) + (height / 2.0) * (height / 2.0)).sqrt()
        }
        // The farthest bounding-box corner from the centroid.
        ShapeKind::Polygon { .. } => [
            (min_lon, max_lat),
            (max_lon, max_lat),
            (min_lon, min_lat),
            (max_lon, min_lat),
        ]
        .iter()
        .map(|&(lon, lat)| get_distance(longitude, latitude, lon, lat))
        .fold(0.0, f64::max),
    } * shape.conversion;

    let mut steps = estimate_steps_by_radius(radius_meters, latitude);
    let encode = |steps: u8| {
        geohash_encode_wgs84(longitude, latitude, steps).unwrap_or(HashBits {
            bits: 0,
            step: steps,
        })
    };
    let mut hash = encode(steps);
    let mut neighbors = geohash_neighbors(hash);

    let decrease_step = {
        let north = geohash_decode(neighbors[0]);
        let south = geohash_decode(neighbors[1]);
        let east = geohash_decode(neighbors[2]);
        let west = geohash_decode(neighbors[3]);
        north.is_some_and(|a| a.latitude.max < max_lat)
            || south.is_some_and(|a| a.latitude.min > min_lat)
            || east.is_some_and(|a| a.longitude.max < max_lon)
            || west.is_some_and(|a| a.longitude.min > min_lon)
    };
    if steps > 1 && decrease_step {
        steps -= 1;
        hash = encode(steps);
        neighbors = geohash_neighbors(hash);
    }

    if steps >= 2
        && let Some(area) = geohash_decode(hash)
    {
        let zero = HashBits::default();
        // Indices: 0 N, 1 S, 2 E, 3 W, 4 NE, 5 NW, 6 SE, 7 SW.
        if area.latitude.min < min_lat {
            neighbors[1] = zero;
            neighbors[7] = zero;
            neighbors[6] = zero;
        }
        if area.latitude.max > max_lat {
            neighbors[0] = zero;
            neighbors[4] = zero;
            neighbors[5] = zero;
        }
        if area.longitude.min < min_lon {
            neighbors[3] = zero;
            neighbors[7] = zero;
            neighbors[5] = zero;
        }
        if area.longitude.max > max_lon {
            neighbors[2] = zero;
            neighbors[6] = zero;
            neighbors[4] = zero;
        }
    }

    let mut out = [hash; 9];
    out[1..].copy_from_slice(&neighbors);
    out
}

fn align_52bits(hash: HashBits) -> u64 {
    hash.bits << (52 - hash.step as u32 * 2)
}

fn get_lat_distance(lat1d: f64, lat2d: f64) -> f64 {
    EARTH_RADIUS_IN_METERS * (deg_rad(lat2d) - deg_rad(lat1d)).abs()
}

/// `geohashGetDistance`: haversine great circle distance in meters.
fn get_distance(lon1d: f64, lat1d: f64, lon2d: f64, lat2d: f64) -> f64 {
    let lon1r = deg_rad(lon1d);
    let lon2r = deg_rad(lon2d);
    let v = ((lon2r - lon1r) / 2.0).sin();
    if v == 0.0 {
        return get_lat_distance(lat1d, lat2d);
    }
    let lat1r = deg_rad(lat1d);
    let lat2r = deg_rad(lat2d);
    let u = ((lat2r - lat1r) / 2.0).sin();
    let a = u * u + lat1r.cos() * lat2r.cos() * v * v;
    2.0 * EARTH_RADIUS_IN_METERS * a.sqrt().asin()
}

// ---------------------------------------------------------------------------
// geo.c helpers
// ---------------------------------------------------------------------------

/// Decode a sorted set score into (longitude, latitude).
fn decode_score(score: f64) -> Option<[f64; 2]> {
    geohash_decode_to_lonlat(HashBits {
        bits: score as u64,
        step: GEO_STEP_MAX,
    })
}

/// Encode a coordinate pair into the 52-bit score Redis stores.
fn encode_score(lon: f64, lat: f64) -> f64 {
    let hash = geohash_encode_wgs84(lon, lat, GEO_STEP_MAX).unwrap_or(HashBits {
        bits: 0,
        step: GEO_STEP_MAX,
    });
    align_52bits(hash) as f64
}

/// `getDoubleFromObjectOrReply`: `msg` replaces the default error text.
fn parse_double(arg: &Bytes, msg: Option<&str>) -> Result<f64, RespValue> {
    let err = || {
        RespValue::error(match msg {
            Some(m) => format!("ERR {m}"),
            None => "ERR value is not a valid float".to_string(),
        })
    };
    let s = std::str::from_utf8(arg).map_err(|_| err())?;
    let v: f64 = s.parse().map_err(|_| err())?;
    // strtod overflow (ERANGE) and NaN are rejected; explicit "inf" is fine.
    if v.is_nan() || (v.is_infinite() && !s.to_ascii_lowercase().contains("inf")) {
        return Err(err());
    }
    Ok(v)
}

/// `extractLongLatOrReply`
fn extract_lonlat(args: &[Bytes]) -> Result<[f64; 2], RespValue> {
    let lon = parse_double(&args[0], None)?;
    let lat = parse_double(&args[1], None)?;
    if !(GEO_LONG_MIN..=GEO_LONG_MAX).contains(&lon) || !(GEO_LAT_MIN..=GEO_LAT_MAX).contains(&lat)
    {
        return Err(RespValue::error(format!(
            "ERR invalid longitude,latitude pair {lon:.6},{lat:.6}"
        )));
    }
    Ok([lon, lat])
}

/// `extractUnitOrReply`: meters per unit.
fn extract_unit(arg: &Bytes) -> Result<f64, RespValue> {
    let u = String::from_utf8_lossy(arg).to_ascii_lowercase();
    match u.as_str() {
        "m" => Ok(1.0),
        "km" => Ok(1000.0),
        "ft" => Ok(0.3048),
        "mi" => Ok(1609.34),
        _ => Err(RespValue::error(
            "ERR unsupported unit provided. please use M, KM, FT, MI",
        )),
    }
}

/// `extractDistanceOrReply`: (radius, conversion).
fn extract_distance(args: &[Bytes]) -> Result<(f64, f64), RespValue> {
    let distance = parse_double(&args[0], Some("need numeric radius"))?;
    if distance < 0.0 {
        return Err(RespValue::error("ERR radius cannot be negative"));
    }
    Ok((distance, extract_unit(&args[1])?))
}

/// `extractBoxOrReply`: (width, height, conversion).
fn extract_box(args: &[Bytes]) -> Result<(f64, f64, f64), RespValue> {
    let w = parse_double(&args[0], Some("need numeric width"))?;
    let h = parse_double(&args[1], Some("need numeric height"))?;
    if h < 0.0 || w < 0.0 {
        return Err(RespValue::error("ERR height or width cannot be negative"));
    }
    Ok((w, h, extract_unit(&args[2])?))
}

/// `fixedpoint_d2string(.., 4)`: distances are reported with 4 decimals.
fn format_distance(d: f64) -> Bytes {
    if d == 0.0 {
        return Bytes::from_static(b"0.0000");
    }
    let svalue = (d * 10000.0).round_ties_even() as i64;
    let value = svalue.unsigned_abs();
    let sign = if svalue < 0 { "-" } else { "" };
    Bytes::from(format!("{sign}{}.{:04}", value / 10000, value % 10000))
}

/// `addReplyHumanLongDouble`: `%.17Lf` with trailing zeroes removed.
fn format_coord(d: f64) -> RespValue {
    let mut s = format!("{d:.17}");
    if s.contains('.') {
        let trimmed = s.trim_end_matches('0').trim_end_matches('.').len();
        s.truncate(trimmed);
    }
    if s == "-0" {
        s = "0".to_string();
    }
    RespValue::bulk_string(Bytes::from(s))
}

fn coord_pair(xy: [f64; 2]) -> RespValue {
    RespValue::array(vec![format_coord(xy[0]), format_coord(xy[1])])
}

/// `geoWithinShape`: the decoded point and its distance from the center.
fn within_shape(shape: &Shape, score: f64) -> Option<([f64; 2], f64)> {
    let xy = decode_score(score)?;
    let [cx, cy] = shape.xy;
    match &shape.kind {
        ShapeKind::Polygon { points } => {
            // PNPOLY ray casting (Valkey's geohashGetDistanceIfInPolygon).
            let mut inside = false;
            let mut j = points.len() - 1;
            for i in 0..points.len() {
                let (a, b) = (points[i], points[j]);
                if (a[1] > xy[1]) != (b[1] > xy[1])
                    && xy[0] < (b[0] - a[0]) * (xy[1] - a[1]) / (b[1] - a[1]) + a[0]
                {
                    inside = !inside;
                }
                j = i;
            }
            inside.then(|| (xy, get_distance(cx, cy, xy[0], xy[1])))
        }
        ShapeKind::Circular { radius } => {
            let distance = get_distance(cx, cy, xy[0], xy[1]);
            if distance > radius * shape.conversion {
                return None;
            }
            Some((xy, distance))
        }
        ShapeKind::Rectangle { width, height } => {
            let width_m = width * shape.conversion;
            let height_m = height * shape.conversion;
            if get_lat_distance(xy[1], cy) > height_m / 2.0 {
                return None;
            }
            if get_distance(xy[0], xy[1], cx, xy[1]) > width_m / 2.0 {
                return None;
            }
            Some((xy, get_distance(cx, cy, xy[0], xy[1])))
        }
    }
}

struct GeoPoint {
    xy: [f64; 2],
    dist: f64,
    score: f64,
    member: Bytes,
}

/// `geoGetPointsInRange`: members with `min <= score < max` inside the shape.
fn points_in_range(
    zset: &SortedSetData,
    min: f64,
    max: f64,
    shape: &Shape,
    out: &mut Vec<GeoPoint>,
    limit: usize,
) {
    let start = ScoreKey {
        score: min,
        member: Bytes::new(),
    };
    for k in zset.scores.range(start..) {
        if k.score >= max {
            break;
        }
        if let Some((xy, dist)) = within_shape(shape, k.score) {
            out.push(GeoPoint {
                xy,
                dist,
                score: k.score,
                member: k.member.clone(),
            });
        }
        if !out.is_empty() && limit != 0 && out.len() >= limit {
            break;
        }
    }
}

/// `membersOfAllNeighbors`
fn members_of_all_neighbors(
    zset: &SortedSetData,
    areas: &[HashBits; 9],
    shape: &Shape,
    limit: usize,
) -> Vec<GeoPoint> {
    let mut out = Vec::new();
    let mut last_processed = 0usize;
    for (i, hash) in areas.iter().enumerate() {
        if hash.is_zero() {
            continue;
        }
        // Huge radii can make adjacent neighbors identical: skip repeats.
        if last_processed != 0 && *hash == areas[last_processed] {
            continue;
        }
        if !out.is_empty() && limit != 0 && out.len() >= limit {
            break;
        }
        let min = align_52bits(*hash);
        let max = align_52bits(HashBits {
            bits: hash.bits + 1,
            step: hash.step,
        });
        points_in_range(zset, min as f64, max as f64, shape, &mut out, limit);
        last_processed = i;
    }
    out
}

enum Lookup<'a> {
    Missing,
    Found(&'a SortedSetData),
}

fn lookup_zset<'a>(ctx: &'a mut CommandContext, key: &Bytes) -> Result<Lookup<'a>, RespValue> {
    match ctx.db().get(key) {
        Some(RedisObject::SortedSet(z)) => Ok(Lookup::Found(z)),
        Some(_) => Err(RespValue::wrong_type()),
        None => Ok(Lookup::Missing),
    }
}

/// Position of `member` in the zset at `key` (which must exist), with
/// Valkey's longLatFromMemberOrReply errors.
fn member_position(
    ctx: &mut CommandContext,
    key: &Bytes,
    member: &Bytes,
) -> Result<[f64; 2], RespValue> {
    let name = String::from_utf8_lossy(member);
    let score = match lookup_zset(ctx, key) {
        Ok(Lookup::Found(z)) => z.score(member),
        _ => None,
    }
    .ok_or_else(|| RespValue::error(format!("ERR member {name} does not exist")))?;
    decode_score(score).ok_or_else(|| {
        RespValue::error(format!(
            "ERR failed to decode, member {name} is not a valid geohash"
        ))
    })
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// GEOADD key [NX|XX] [CH] longitude latitude member [...]
pub fn cmd_geoadd(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let (mut nx, mut xx, mut ch) = (false, false, false);
    let mut longidx = 2;
    while longidx < ctx.args.len() {
        match String::from_utf8_lossy(&ctx.args[longidx])
            .to_ascii_lowercase()
            .as_str()
        {
            "nx" => nx = true,
            "xx" => xx = true,
            "ch" => ch = true,
            _ => break,
        }
        longidx += 1;
    }

    let remaining = ctx.args.len() - longidx;
    if !remaining.is_multiple_of(3) || (xx && nx) || remaining == 0 {
        return RespValue::error("ERR syntax error");
    }

    let mut entries = Vec::with_capacity(remaining / 3);
    for chunk in ctx.args[longidx..].chunks(3) {
        let xy = match extract_lonlat(&chunk[0..2]) {
            Ok(xy) => xy,
            Err(e) => return e,
        };
        entries.push((encode_score(xy[0], xy[1]), chunk[2].clone()));
    }

    // ZADD semantics.
    match ctx.db().get(&key) {
        Some(RedisObject::SortedSet(_)) => {}
        Some(_) => return RespValue::wrong_type(),
        None if xx => return RespValue::integer(0),
        None => {}
    }
    let RedisObject::SortedSet(zset) = ctx
        .db()
        .get_or_insert_with(&key, || RedisObject::SortedSet(SortedSetData::new()))
    else {
        return RespValue::wrong_type();
    };

    let (mut added, mut updated) = (0i64, 0i64);
    for (score, member) in entries {
        match zset.score(&member) {
            Some(old) => {
                if nx {
                    continue;
                }
                if old != score {
                    zset.insert(member, score);
                    updated += 1;
                }
            }
            None => {
                if xx {
                    continue;
                }
                zset.insert(member, score);
                added += 1;
            }
        }
    }
    let empty = zset.is_empty();
    if empty {
        ctx.db().remove(&key);
    }
    // GEOADD runs as ZADD in Redis.
    if added > 0 || updated > 0 {
        ctx.notify(crate::notification::ZSET, "zadd", &key);
    }
    RespValue::integer(if ch { added + updated } else { added })
}

/// GEOPOS key [member ...]
pub fn cmd_geopos(ctx: &mut CommandContext) -> RespValue {
    let key = ctx.args[1].clone();
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    match lookup_zset(ctx, &key) {
        Err(e) => e,
        Ok(Lookup::Missing) => {
            RespValue::array(members.iter().map(|_| RespValue::NullArray).collect())
        }
        Ok(Lookup::Found(zset)) => RespValue::array(
            members
                .iter()
                .map(|m| match zset.score(m).and_then(decode_score) {
                    Some(xy) => coord_pair(xy),
                    None => RespValue::NullArray,
                })
                .collect(),
        ),
    }
}

/// GEODIST key member1 member2 [M|KM|FT|MI]
pub fn cmd_geodist(ctx: &mut CommandContext) -> RespValue {
    let mut to_meter = 1.0;
    if ctx.args.len() == 5 {
        to_meter = match extract_unit(&ctx.args[4]) {
            Ok(v) => v,
            Err(e) => return e,
        };
    } else if ctx.args.len() > 5 {
        return RespValue::error("ERR syntax error");
    }
    let key = ctx.args[1].clone();
    let m1 = ctx.args[2].clone();
    let m2 = ctx.args[3].clone();
    let zset = match lookup_zset(ctx, &key) {
        Err(e) => return e,
        Ok(Lookup::Missing) => return RespValue::Null,
        Ok(Lookup::Found(z)) => z,
    };
    let (Some(s1), Some(s2)) = (zset.score(&m1), zset.score(&m2)) else {
        return RespValue::Null;
    };
    match (decode_score(s1), decode_score(s2)) {
        (Some(a), Some(b)) => RespValue::bulk_string(format_distance(
            get_distance(a[0], a[1], b[0], b[1]) / to_meter,
        )),
        _ => RespValue::Null,
    }
}

/// GEOHASH key [member ...]
pub fn cmd_geohash(ctx: &mut CommandContext) -> RespValue {
    const ALPHABET: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
    let key = ctx.args[1].clone();
    let members: Vec<Bytes> = ctx.args[2..].to_vec();
    let zset = match lookup_zset(ctx, &key) {
        Err(e) => return e,
        Ok(Lookup::Missing) => {
            return RespValue::array(members.iter().map(|_| RespValue::Null).collect());
        }
        Ok(Lookup::Found(z)) => z,
    };
    let standard_long = Range {
        min: -180.0,
        max: 180.0,
    };
    let standard_lat = Range {
        min: -90.0,
        max: 90.0,
    };
    RespValue::array(
        members
            .iter()
            .map(|m| {
                let Some(xy) = zset.score(m).and_then(decode_score) else {
                    return RespValue::Null;
                };
                // Re-encode with the standard -90..90 latitude range.
                let hash = geohash_encode(standard_long, standard_lat, xy[0], xy[1], 26)
                    .unwrap_or_default();
                let mut buf = [0u8; 11];
                for (i, c) in buf.iter_mut().enumerate() {
                    let idx = if i == 10 {
                        0
                    } else {
                        ((hash.bits >> (52 - (i + 1) * 5)) & 0x1f) as usize
                    };
                    *c = ALPHABET[idx];
                }
                RespValue::bulk_string(Bytes::copy_from_slice(&buf))
            })
            .collect(),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Variant {
    /// GEORADIUS / GEORADIUS_RO
    Coords {
        nostore: bool,
    },
    /// GEORADIUSBYMEMBER / GEORADIUSBYMEMBER_RO
    Member {
        nostore: bool,
    },
    Search,
    SearchStore,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sort {
    None,
    Asc,
    Desc,
}

/// `georadiusGeneric`
fn georadius_generic(ctx: &mut CommandContext, src_idx: usize, variant: Variant) -> RespValue {
    let src = ctx.args[src_idx].clone();
    let exists = match lookup_zset(ctx, &src) {
        Err(e) => return e,
        Ok(Lookup::Missing) => false,
        Ok(Lookup::Found(_)) => true,
    };
    let args = ctx.args.clone();
    let is_search = matches!(variant, Variant::Search | Variant::SearchStore);
    let nostore = matches!(
        variant,
        Variant::Coords { nostore: true } | Variant::Member { nostore: true }
    );

    let mut storekey: Option<Bytes> = None;
    let mut storedist = false;
    let mut shape = Shape {
        xy: [0.0, 0.0],
        conversion: 1.0,
        kind: ShapeKind::Circular { radius: 0.0 },
    };

    let base_args = match variant {
        Variant::Coords { .. } => {
            shape.xy = match extract_lonlat(&args[2..4]) {
                Ok(xy) => xy,
                Err(e) => return e,
            };
            let (radius, conversion) = match extract_distance(&args[4..6]) {
                Ok(v) => v,
                Err(e) => return e,
            };
            shape.kind = ShapeKind::Circular { radius };
            shape.conversion = conversion;
            6
        }
        Variant::Member { .. } if !exists => 5,
        Variant::Member { .. } => {
            shape.xy = match member_position(ctx, &src, &args[2]) {
                Ok(xy) => xy,
                Err(e) => return e,
            };
            let (radius, conversion) = match extract_distance(&args[3..5]) {
                Ok(v) => v,
                Err(e) => return e,
            };
            shape.kind = ShapeKind::Circular { radius };
            shape.conversion = conversion;
            5
        }
        Variant::Search => 2,
        Variant::SearchStore => {
            storekey = Some(args[1].clone());
            3
        }
    };

    let (mut withdist, mut withhash, mut withcoords) = (false, false, false);
    let (mut frommember, mut fromloc, mut byradius, mut bybox) = (false, false, false, false);
    let mut bypolygon = false;
    let mut sort = Sort::None;
    let mut any = false;
    let mut count: i64 = 0;

    let remaining = args.len().saturating_sub(base_args);
    let mut i = 0;
    while i < remaining {
        let arg = String::from_utf8_lossy(&args[base_args + i]).to_ascii_lowercase();
        let has = |n: usize| i + n < remaining;
        match arg.as_str() {
            "withdist" => withdist = true,
            "withhash" => withhash = true,
            "withcoord" => withcoords = true,
            "any" => any = true,
            "asc" => sort = Sort::Asc,
            "desc" => sort = Sort::Desc,
            "count" if has(1) => {
                count = match super::parse::int(&args[base_args + i + 1]) {
                    Some(v) => v,
                    None => {
                        return RespValue::error("ERR value is not an integer or out of range");
                    }
                };
                if count <= 0 {
                    return RespValue::error("ERR COUNT must be > 0");
                }
                i += 1;
            }
            "store" | "storedist" if has(1) && !nostore && !is_search => {
                storekey = Some(args[base_args + i + 1].clone());
                storedist = arg == "storedist";
                i += 1;
            }
            "storedist" if variant == Variant::SearchStore => storedist = true,
            "frommember" if has(1) && is_search && !fromloc && !bypolygon => {
                if exists {
                    shape.xy = match member_position(ctx, &src, &args[base_args + i + 1]) {
                        Ok(xy) => xy,
                        Err(e) => return e,
                    };
                }
                frommember = true;
                i += 1;
            }
            "fromlonlat" if has(2) && is_search && !frommember && !bypolygon => {
                shape.xy = match extract_lonlat(&args[base_args + i + 1..base_args + i + 3]) {
                    Ok(xy) => xy,
                    Err(e) => return e,
                };
                fromloc = true;
                i += 2;
            }
            "byradius" if has(2) && is_search && !bybox && !bypolygon => {
                let (radius, conversion) =
                    match extract_distance(&args[base_args + i + 1..base_args + i + 3]) {
                        Ok(v) => v,
                        Err(e) => return e,
                    };
                shape.kind = ShapeKind::Circular { radius };
                shape.conversion = conversion;
                byradius = true;
                i += 2;
            }
            "bybox" if has(3) && is_search && !byradius && !bypolygon => {
                let (width, height, conversion) =
                    match extract_box(&args[base_args + i + 1..base_args + i + 4]) {
                        Ok(v) => v,
                        Err(e) => return e,
                    };
                shape.kind = ShapeKind::Rectangle { width, height };
                shape.conversion = conversion;
                bybox = true;
                i += 3;
            }
            "bypolygon"
                if has(2) && is_search && !byradius && !bybox && !frommember && !fromloc =>
            {
                let n = match super::parse::int(&args[base_args + i + 1]) {
                    Some(n) if (i32::MIN as i64..=i32::MAX as i64).contains(&n) => n,
                    _ => return RespValue::error("ERR invalid number of vertices"),
                };
                let possible = ((remaining - i - 2) / 2) as i64;
                if n < 3 || possible < n {
                    return RespValue::error(
                        "ERR GEOSEARCH BYPOLYGON must have at least 3 vertices",
                    );
                }
                let first = base_args + i + 2;
                let mut points = Vec::with_capacity(n as usize);
                for v in 0..n as usize {
                    match extract_lonlat(&args[first + 2 * v..first + 2 * v + 2]) {
                        Ok(xy) => points.push(xy),
                        Err(e) => return e,
                    }
                }
                // A repeated BYPOLYGON replaces the previous polygon.
                shape = polygon_shape(points);
                bypolygon = true;
                i += 1 + 2 * n as usize;
            }
            _ => return RespValue::error("ERR syntax error"),
        }
        i += 1;
    }

    if storekey.is_some() && (withdist || withhash || withcoords) {
        return RespValue::error(format!(
            "ERR {} is not compatible with WITHDIST, WITHHASH and WITHCOORD options",
            if variant == Variant::SearchStore {
                "GEOSEARCHSTORE"
            } else {
                "STORE option in GEORADIUS"
            }
        ));
    }
    let cmd_name = String::from_utf8_lossy(&args[0]).into_owned();
    if is_search && !(frommember || fromloc) && !bypolygon {
        return RespValue::error(format!(
            "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {cmd_name}"
        ));
    }
    if is_search && !(byradius || bybox || bypolygon) {
        return RespValue::error(format!(
            "ERR exactly one of BYRADIUS, BYBOX and BYPOLYGON can be specified for {cmd_name}"
        ));
    }
    if any && count == 0 {
        return RespValue::error("ERR the ANY argument requires COUNT argument");
    }

    if !exists {
        return match storekey {
            Some(dest) => {
                let db = ctx.db();
                if db.remove(&dest).is_some() {
                    db.notify(crate::notification::GENERIC, "del", &dest);
                }
                RespValue::integer(0)
            }
            None => RespValue::array(vec![]),
        };
    }

    if count != 0 && sort == Sort::None && !any {
        sort = Sort::Asc;
    }

    let areas = calculate_areas(&shape);
    let limit = if any { count as usize } else { 0 };
    let mut points = match lookup_zset(ctx, &src) {
        Ok(Lookup::Found(z)) => members_of_all_neighbors(z, &areas, &shape, limit),
        Ok(Lookup::Missing) => Vec::new(),
        Err(e) => return e,
    };

    if points.is_empty() && storekey.is_none() {
        return RespValue::array(vec![]);
    }

    match sort {
        Sort::Asc => points.sort_by(|a, b| a.dist.total_cmp(&b.dist)),
        Sort::Desc => points.sort_by(|a, b| b.dist.total_cmp(&a.dist)),
        Sort::None => {}
    }
    if count != 0 && (count as usize) < points.len() {
        points.truncate(count as usize);
    }

    if let Some(dest) = storekey {
        let mut zset = SortedSetData::new();
        for gp in &points {
            let score = if storedist {
                gp.dist / shape.conversion
            } else {
                gp.score
            };
            zset.insert(gp.member.clone(), score);
        }
        let n = points.len() as i64;
        let event = if is_search {
            "geosearchstore"
        } else {
            "georadiusstore"
        };
        ctx.db().store_result(
            dest,
            RedisObject::SortedSet(zset),
            crate::notification::ZSET,
            event,
        );
        return RespValue::integer(n);
    }

    let with_any = withdist || withhash || withcoords;
    RespValue::array(
        points
            .into_iter()
            .map(|gp| {
                if !with_any {
                    return RespValue::bulk_string(gp.member);
                }
                let mut item = vec![RespValue::bulk_string(gp.member)];
                if withdist {
                    item.push(RespValue::bulk_string(format_distance(
                        gp.dist / shape.conversion,
                    )));
                }
                if withhash {
                    item.push(RespValue::integer(gp.score as i64));
                }
                if withcoords {
                    item.push(coord_pair(gp.xy));
                }
                RespValue::array(item)
            })
            .collect(),
    )
}

/// GEORADIUS key longitude latitude radius unit [options] [STORE|STOREDIST key]
pub fn cmd_georadius(ctx: &mut CommandContext) -> RespValue {
    georadius_generic(ctx, 1, Variant::Coords { nostore: false })
}

/// GEORADIUS_RO: GEORADIUS without STORE/STOREDIST.
pub fn cmd_georadius_ro(ctx: &mut CommandContext) -> RespValue {
    georadius_generic(ctx, 1, Variant::Coords { nostore: true })
}

/// GEORADIUSBYMEMBER key member radius unit [options] [STORE|STOREDIST key]
pub fn cmd_georadiusbymember(ctx: &mut CommandContext) -> RespValue {
    georadius_generic(ctx, 1, Variant::Member { nostore: false })
}

/// GEORADIUSBYMEMBER_RO: GEORADIUSBYMEMBER without STORE/STOREDIST.
pub fn cmd_georadiusbymember_ro(ctx: &mut CommandContext) -> RespValue {
    georadius_generic(ctx, 1, Variant::Member { nostore: true })
}

/// GEOSEARCH key FROMMEMBER m|FROMLONLAT lon lat BYRADIUS r u|BYBOX w h u [options]
pub fn cmd_geosearch(ctx: &mut CommandContext) -> RespValue {
    georadius_generic(ctx, 1, Variant::Search)
}

/// GEOSEARCHSTORE dest src ... [STOREDIST]
pub fn cmd_geosearchstore(ctx: &mut CommandContext) -> RespValue {
    georadius_generic(ctx, 2, Variant::SearchStore)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scores_match_redis() {
        // Values from the Redis test suite ("Check geoset values").
        assert_eq!(encode_score(-74.0131604, 40.7126674), 1791873972053020.0);
        assert_eq!(encode_score(-73.9454966, 40.747533), 1791875804419201.0);
    }

    #[test]
    fn distance_format_rounds_like_redis() {
        assert_eq!(format_distance(0.0), Bytes::from_static(b"0.0000"));
        assert_eq!(format_distance(0.77504), Bytes::from_static(b"0.7750"));
    }

    #[test]
    fn coord_format_trims_zeroes() {
        assert_eq!(format_coord(10.5), RespValue::bulk_string("10.5"));
        assert_eq!(format_coord(-0.0), RespValue::bulk_string("0"));
    }
}

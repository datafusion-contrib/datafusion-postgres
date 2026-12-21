use geo_postgis::ToPostgis;
use geo_traits::to_geo::{
    ToGeoGeometry, ToGeoGeometryCollection, ToGeoLineString, ToGeoMultiLineString, ToGeoMultiPoint,
    ToGeoMultiPolygon, ToGeoPoint, ToGeoPolygon, ToGeoRect,
};
use geoarrow::array::{AsGeoArrowArray, GeoArrowArray, GeoArrowArrayAccessor};
use geoarrow_schema::GeoArrowType;
use pgwire::api::results::FieldInfo;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::types::ToSqlText;
use postgres_types::ToSql;

use crate::encoder::Encoder;

/// Encodes the geometry at `idx` of `array`, with `convert` turning it into a
/// Postgres value.
fn encode_with<'a, T: Encoder, A: GeoArrowArrayAccessor<'a>, V: ToSql + ToSqlText>(
    encoder: &mut T,
    array: &'a A,
    idx: usize,
    pg_field: &FieldInfo,
    convert: impl FnOnce(A::Item) -> V,
) -> PgWireResult<()> {
    if array.is_null(idx) {
        return encoder.encode_field(&None::<V>, pg_field);
    }
    let value = array
        .value(idx)
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
    encoder.encode_field(&convert(value), pg_field)
}

pub fn encode_geo<T: Encoder>(
    encoder: &mut T,
    geoarrow_type: GeoArrowType,
    arr: &dyn GeoArrowArray,
    idx: usize,
    pg_field: &FieldInfo,
) -> PgWireResult<()> {
    match geoarrow_type {
        GeoArrowType::Point(_) => encode_with(encoder, arr.as_point(), idx, pg_field, |v| {
            v.to_point().to_postgis_with_srid(None)
        }),
        GeoArrowType::LineString(_) => {
            encode_with(encoder, arr.as_line_string(), idx, pg_field, |v| {
                v.to_line_string().to_postgis_with_srid(None)
            })
        }
        GeoArrowType::Polygon(_) => encode_with(encoder, arr.as_polygon(), idx, pg_field, |v| {
            v.to_polygon().to_postgis_with_srid(None)
        }),
        GeoArrowType::MultiPoint(_) => {
            encode_with(encoder, arr.as_multi_point(), idx, pg_field, |v| {
                v.to_multi_point().to_postgis_with_srid(None)
            })
        }
        GeoArrowType::MultiLineString(_) => {
            encode_with(encoder, arr.as_multi_line_string(), idx, pg_field, |v| {
                v.to_multi_line_string().to_postgis_with_srid(None)
            })
        }
        GeoArrowType::MultiPolygon(_) => {
            encode_with(encoder, arr.as_multi_polygon(), idx, pg_field, |v| {
                v.to_multi_polygon().to_postgis_with_srid(None)
            })
        }
        GeoArrowType::GeometryCollection(_) => {
            encode_with(encoder, arr.as_geometry_collection(), idx, pg_field, |v| {
                v.to_geometry_collection().to_postgis_with_srid(None)
            })
        }
        GeoArrowType::Rect(_) => encode_with(encoder, arr.as_rect(), idx, pg_field, |v| {
            v.to_rect().to_polygon().to_postgis_with_srid(None)
        }),
        GeoArrowType::Geometry(_) => encode_with(encoder, arr.as_geometry(), idx, pg_field, |v| {
            v.to_geometry().to_postgis_with_srid(None)
        }),
        GeoArrowType::Wkt(_) => encode_with(encoder, arr.as_wkt::<i32>(), idx, pg_field, |v| {
            v.to_string()
        }),
        GeoArrowType::LargeWkt(_) => {
            encode_with(encoder, arr.as_wkt::<i64>(), idx, pg_field, |v| {
                v.to_string()
            })
        }
        GeoArrowType::WktView(_) => {
            encode_with(encoder, arr.as_wkt_view(), idx, pg_field, |v| v.to_string())
        }
        GeoArrowType::Wkb(_) => encode_with(encoder, arr.as_wkb::<i32>(), idx, pg_field, |v| {
            v.buf().to_vec()
        }),
        GeoArrowType::LargeWkb(_) => {
            encode_with(encoder, arr.as_wkb::<i64>(), idx, pg_field, |v| {
                v.buf().to_vec()
            })
        }
        GeoArrowType::WkbView(_) => encode_with(encoder, arr.as_wkb_view(), idx, pg_field, |v| {
            v.buf().to_vec()
        }),
    }
}

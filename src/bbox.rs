//! A box on the map.
use anyhow::{Context, Error, Result, bail, ensure};
use std::str::FromStr;

/// Edges in degrees times 10^7, the precision OSM itself stores. Points on an edge are inside.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bbox {
    pub west: i64,
    pub south: i64,
    pub east: i64,
    pub north: i64,
}

impl Bbox {
    pub fn has_lat(&self, lat: i64) -> bool {
        self.south <= lat && lat <= self.north
    }

    pub fn contains(&self, lat: i64, lon: i64) -> bool {
        self.has_lat(lat) && self.west <= lon && lon <= self.east
    }
}

impl FromStr for Bbox {
    type Err = Error;

    /// `WEST,SOUTH,EAST,NORTH` in degrees, the order osmium uses.
    fn from_str(s: &str) -> Result<Self> {
        let edges: Vec<i64> = s
            .split(',')
            .map(|x| Ok((x.trim().parse::<f64>()? * 1e7).round() as i64))
            .collect::<Result<_>>()
            .with_context(|| format!("--bbox takes four numbers, not {s}"))?;
        let [west, south, east, north] = edges[..] else {
            bail!("--bbox takes four numbers, not {s}")
        };
        ensure!(
            west < east && south < north,
            "--bbox order is west,south,east,north, unlike {s}"
        );
        Ok(Bbox {
            west,
            south,
            east,
            north,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses() {
        let b: Bbox = "103.55, 1.15,104.15,1.50".parse().unwrap();
        assert_eq!(
            (b.west, b.south, b.east, b.north),
            (1_035_500_000, 11_500_000, 1_041_500_000, 15_000_000)
        );
        assert!(b.contains(11_500_000, 1_041_500_000));
        assert!(!b.contains(11_499_999, 1_041_500_000));
        for bad in ["", "1,2,3", "1,2,3,4,5", "a,2,3,4", "3,2,1,4", "1,4,3,2"] {
            assert!(bad.parse::<Bbox>().is_err(), "{bad}");
        }
    }
}

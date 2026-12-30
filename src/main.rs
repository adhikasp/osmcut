//! Cut bounding boxes out of an OSM planet file, with the same result as
//! `osmium extract --strategy smart`, but reading the big file once instead of three times.
mod bbox;
mod block;
mod cut;
mod disk;
mod idset;
mod pipeline;
mod proto;
mod write;

use anyhow::{Context, Result, bail, ensure};
use cut::Cut;
use std::path::PathBuf;

const USAGE: &str = "\
usage: osmcut IN.osm.pbf OUT.osm.pbf --bbox WEST,SOUTH,EAST,NORTH [OUT2.osm.pbf --bbox ...] [--threads N]

Every output file goes with its own --bbox, in the same order. All are cut in one read of the input.";

struct Args {
    input: PathBuf,
    cuts: Vec<Cut>,
    threads: usize,
}

fn args(mut it: impl Iterator<Item = String>) -> Result<Args> {
    let (mut files, mut boxes) = (Vec::new(), Vec::new());
    let mut threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    while let Some(a) = it.next() {
        match a.as_str() {
            "--bbox" | "-b" => boxes.push(it.next().context(USAGE)?.parse()?),
            "--threads" => {
                let n = it.next().context(USAGE)?;
                threads = n.parse().context("--threads takes a number")?;
            }
            _ if a.starts_with('-') => bail!(USAGE),
            _ => files.push(PathBuf::from(a)),
        }
    }
    ensure!(files.len() >= 2 && !boxes.is_empty(), USAGE);
    let input = files.remove(0);
    ensure!(
        files.len() == boxes.len(),
        "{} output files but {} boxes\n\n{USAGE}",
        files.len(),
        boxes.len()
    );
    ensure!(threads > 0, "--threads must be at least 1");
    let cuts = files.into_iter().zip(boxes);
    Ok(Args {
        input,
        cuts: cuts.map(|(output, bbox)| Cut { output, bbox }).collect(),
        threads,
    })
}

fn main() -> Result<()> {
    if std::env::args().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let a = args(std::env::args().skip(1))?;
    cut::cut(&a.input, &a.cuts, a.threads)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> Result<Args> {
        args(line.split(' ').map(String::from))
    }

    #[test]
    fn pairs_outputs_with_boxes() {
        let a = parse("in a --bbox 1,2,3,4 b --bbox 5,6,7,8 --threads 3").unwrap();
        assert_eq!((a.input, a.threads), (PathBuf::from("in"), 3));
        let got: Vec<_> = a.cuts.iter().map(|c| (c.output.to_str(), c.bbox)).collect();
        let want = [("a", "1,2,3,4"), ("b", "5,6,7,8")];
        assert_eq!(got, want.map(|(f, b)| (Some(f), b.parse().unwrap())));
    }

    #[test]
    fn refuses_what_does_not_add_up() {
        for bad in [
            "in",
            "in a",
            "in --bbox 1,2,3,4",
            "in a b --bbox 1,2,3,4",
            "in a --bbox 1,2,3,4 --bbox 5,6,7,8",
            "in a --bbox",
            "in a --bbox 1,2,3,4 --threads 0",
            "in a --bbox 1,2,3,4 --wat",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
}

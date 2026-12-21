"""Build a dev sample spread across the whole month: keep every Nth row."""
import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Create an evenly spread sample")
    parser.add_argument("--src", default="data/raw/PS_20174392719_1491204439457_log.csv")
    parser.add_argument("--dst", default="data/sample/paysim_500k.csv")
    parser.add_argument("--every", type=int, default=13)
    args = parser.parse_args()

    kept = 0
    with open(args.src, encoding="utf-8") as fin, open(
        args.dst, "w", encoding="utf-8", newline=""
    ) as fout:
        fout.write(fin.readline())  # header
        for i, line in enumerate(fin):
            if i % args.every == 0:
                fout.write(line)
                kept += 1
    print(f"Wrote {kept} rows to {args.dst}")


if __name__ == "__main__":
    main()
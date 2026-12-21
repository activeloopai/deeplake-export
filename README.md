# Deep Lake export tool

The hosted Activeloop platform (**app.activeloop.ai**) shuts down on **January 18, 2027**.
After that date, datasets stored in Activeloop-managed storage are **deleted** and `al://` paths stop working.

`deeplake_export.py` copies your datasets to a folder you control, with all versions, branches and tags,
and then checks that each copy opens **with the platform switched off**.

> [!IMPORTANT]
> Export before **January 18, 2027**. Large datasets can take hours or days to download, so start early.
> The export can be stopped and resumed at any time: run the same command again.

The open-source `deeplake` Python library is **not** affected. You can keep using it on your own
storage (local disk, S3, GCS, Azure) after the shutdown.

---

## Who needs to do what

| Your dataset is stored in... | What you need to do |
|---|---|
| **Activeloop storage** (created on app.activeloop.ai without connecting your own bucket) | **Export it.** This data is deleted after the shutdown. |
| **Your own bucket** (S3 / GCS / Azure connected to the platform) | The data stays in your bucket. Run the tool to **check** that it opens without the platform. |
| Datasets with **link columns** (images/files referenced by URL) | Run the tool. It finds links that only the platform could read and saves those files. |

Not sure which applies to you? Run `inventory` (step 3 below). It lists every dataset and what it needs.

---

## Quick start

### 1. Download the script

```bash
curl -fsSLO https://raw.githubusercontent.com/activeloopai/deeplake-export/main/deeplake_export.py
```

Or clone the repository, or download `deeplake_export.py` from the
[latest release](https://github.com/activeloopai/deeplake-export/releases/latest).
It is one readable Python file. You are welcome to read it before running it.

### 2. Install the requirements (Python 3.9 or newer)

We recommend a fresh virtual environment, because the tool needs `deeplake` **4.7.7**:

```bash
python3 -m venv deeplake-export-env
source deeplake-export-env/bin/activate        # Windows: deeplake-export-env\Scripts\activate
pip install -r https://raw.githubusercontent.com/activeloopai/deeplake-export/main/requirements.txt
# or: pip install "deeplake==4.7.7" boto3
```

### 3. Create an API token and list your datasets

On [app.activeloop.ai](https://app.activeloop.ai), open **your profile → API tokens** and create a token.

```bash
export ACTIVELOOP_TOKEN=<your token>             # Windows PowerShell: $env:ACTIVELOOP_TOKEN="<your token>"

python deeplake_export.py inventory --all-orgs   # or: --org my-org
```

This prints every dataset with where it is stored (`hosted` or `own_bucket`) and what it needs.
Add `--out inventory.json` to save the list.

### 4. Export

```bash
python deeplake_export.py export --all-orgs --dest ./deeplake-exports
# or a single organization:   --org my-org
# or specific datasets:       --dataset al://my-org/my-dataset --dataset al://my-org/other
```

Make sure the destination disk has enough free space (the `inventory` sizes and your platform usage page help here).
If the command is interrupted, **run it again**. Files already copied and checked are skipped.

### 5. Read the report

When it finishes, open **`./deeplake-exports/REPORT.md`**. It has one row per dataset:

| Result | Meaning |
|---|---|
| `done` | Copied and verified without the platform. Nothing else to do. |
| `in your bucket; opens without the platform` | Stored in your bucket and it opens with your own credentials. Nothing else to do. |
| `copied; LINKS NEED ATTENTION` | The dataset is copied, but some linked files are not readable yet. See [Link columns](#link-columns). |
| `in your bucket; DOES NOT OPEN without the platform yet` | Give this machine read access to the bucket (see [Datasets in your own bucket](#datasets-in-your-own-bucket)), or re-run with `--copy-own-bucket`. |
| `COPY DID NOT VERIFY` | Run the same export command again. It copies what changed and checks again. |
| `FAILED` | The error is in the "What to do" column and in `export.log`. |
| `nothing to copy` | The platform never had a cloud copy of this dataset (it was registered from a local path). |

### 6. (Optional) Check a copy again later

```bash
python deeplake_export.py verify ./deeplake-exports/my-org/my-dataset
```

This opens the copy with the platform switched off and reads samples from every column.

---

## Opening your exported data

Each dataset has a `NAME.export/HOW_TO_OPEN.md` next to it with the exact code. Typically:

```python
import deeplake
ds = deeplake.open("./deeplake-exports/my-org/my-dataset")   # deeplake >= 4.7.7
print(ds.branches, ds.tags, ds.history)
```

You can then keep it on local disk or upload the folder to your own bucket and open it from there
(`deeplake.open("s3://my-bucket/my-dataset")`).

### Output layout

```
deeplake-exports/
├── REPORT.md                       # one row per dataset: result and what to do
├── export.log                      # full log
└── my-org/
    ├── my-dataset/                 # the dataset (all versions, branches, tags)
    ├── my-dataset.export/          # HOW_TO_OPEN.md, manifest.json, links.json
    ├── my-dataset.linked_files/    # only if links needed saving (see below)
    └── my-dataset.standalone/      # only if a standalone copy was built (see below)
```

---

## Datasets in your own bucket

If a dataset is stored in your own S3 / GCS / Azure bucket, the data is not deleted. By default the tool
does **not** copy it. It checks that it opens directly from your bucket with **your own credentials** and no platform:

- **S3**: the standard AWS credential chain (`AWS_PROFILE`, or `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`)
- **GCS**: `GOOGLE_APPLICATION_CREDENTIALS`
- **Azure**: `AZURE_STORAGE_ACCOUNT_NAME` with an account key or SAS token

Check one dataset by hand:

```bash
python deeplake_export.py check-direct s3://my-bucket/path/to/dataset
```

To copy these datasets anyway, add `--copy-own-bucket` to the export command.

---

## Link columns

Some datasets store URLs (for example `s3://...` or `https://...` image paths) instead of the data itself.
For each link column the tool groups the URLs by bucket or host and tries to read a sample **with your own credentials only**:

- **Readable with your credentials**: nothing to do.
- **Readable only through the platform** (e.g. the platform held the bucket credentials): the tool downloads
  those files into `NAME.linked_files/` and builds a **standalone copy** (`NAME.standalone/`) whose links point at the local files.
  `HOW_TO_OPEN.md` says which copy to use.
- **Not readable at all**: they were already broken before the export. They are listed in `links.json`.

If the bucket is **yours**, giving this machine read access to it is enough. You don't need to download anything.
Then run `verify` again.

Useful options:

| Option | Effect |
|---|---|
| `--max-link-download-gb N` | Largest download of linked files done without stopping (default 50). The report tells you the size needed. |
| `--materialize-links none` | Only report links, don't download them. |
| `--main-only` | Build standalone copies for the `main` branch only (default: every branch and tag). |

Links to saved files are absolute paths. If you move the export folder, leave a symbolic link at the old location.

---

## Linked datasets

A dataset can have a branch that is a **link to another platform dataset** (created with `deeplake.link`, pointing at `al://org/other`).
Those `al://` targets disappear with the platform, so the tool:

1. Exports the target dataset first (into `deeplake-exports/<org>/<other>`), and
2. Rewrites the link so that it points at the exported copy.

If the target could not be exported automatically (for example, you don't have access to it), export it separately, then run:

```bash
python deeplake_export.py relink-dataset ./deeplake-exports/my-org/my-dataset al://other-org/other ./deeplake-exports/other-org/other
```

Use the same command if you later **move** an exported target to a new location
(use its old local path as the second argument).

**"the dataset links are in compressed log files this tool cannot rewrite"**: the target dataset was still exported
in full, but the linked branch cannot be pointed at it automatically. Open the target's export directly
(`deeplake.open("./deeplake-exports/<org>/<other>")`). If you need the linked branch to work as before,
[open an issue](https://github.com/activeloopai/deeplake-export/issues) and we will help.

---

## Old (v3) datasets

Datasets written by `deeplake` < 4.0 are copied in the v3 format, with all their versions and branches.

- To open **all versions and branches**, use `deeplake` 3.x (`pip install "deeplake<4"`, Python 3.8 to 3.11):
  `ds = deeplake.load("./deeplake-exports/my-org/my-dataset", read_only=True)`
- With `deeplake` 4.x you can read the **latest version** through `deeplake.query('SELECT * FROM "<path>"')`.
- If the platform managed the link credentials, call `ds.populate_creds("<key>", from_environment=True)` after loading.
  The key names are in `HOW_TO_OPEN.md`.
- **Linked files of v3 datasets that only the platform could read are not downloaded by this tool.** The report lists them. Copy them yourself before the shutdown.

---

## All commands

```
python deeplake_export.py inventory      [--dataset al://ORG/NAME] [--org ORG] [--all-orgs] [--out FILE]
python deeplake_export.py export         (--dataset ... | --org ... | --all-orgs) --dest DIR [options]
python deeplake_export.py verify         PATH
python deeplake_export.py check-direct   s3://... | gcs://... | azure://... | PATH
python deeplake_export.py relink-dataset PATH OLD_TARGET NEW_TARGET
```

Main `export` options: `--workers N` (parallel downloads, default 16), `--full-verify` (read every row, like a training loop),
`--force` (export again), `--copy-own-bucket`, plus the link options above. Run `python deeplake_export.py export --help` for all of them.

---

## Troubleshooting

| Message | What to do |
|---|---|
| `no token: set ACTIVELOOP_TOKEN` | Create a token on app.activeloop.ai (profile → API tokens) and `export ACTIVELOOP_TOKEN=...` |
| `the token was refused` | The token expired or was revoked. Create a new one. |
| `deeplake X is installed; this tool needs 4.7.7 or later` | Use a fresh virtual environment: `pip install "deeplake==4.7.7" boto3` |
| `... exists but this tool did not verify it` | A previous run left a folder behind. Move it away or add `--force`. |
| The export stopped (network, laptop sleep, Ctrl+C) | Run the same command again. It resumes. |
| Anything else | See `export.log` in the destination folder, then [open an issue](https://github.com/activeloopai/deeplake-export/issues). |

---

## Security

- The tool talks only to `app.activeloop.ai`, to the storage your datasets live in, and to the hosts your link columns point at.
- Your token is read from `ACTIVELOOP_TOKEN` (or `--token`) and is not saved by the tool. It is kept out of its logs and manifests.
- **Activeloop will never ask you for your token or cloud keys by email.** The only official sources of this tool are
  this repository (`github.com/activeloopai/deeplake-export`) and links from `activeloop.ai`.
- Please report security issues to **support@activeloop.ai** rather than in a public issue.

## Help

- Questions or problems: [open an issue](https://github.com/activeloopai/deeplake-export/issues) (please don't paste tokens or keys), or email **support@activeloop.ai**.
- Include the relevant lines from `REPORT.md` and `export.log`.

## License

[Apache License 2.0](LICENSE)

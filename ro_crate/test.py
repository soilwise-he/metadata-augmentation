from pathlib import Path
from fetch import process_rocrate

import sys, traceback

sys.path.append(str(Path(__file__).resolve().parent.parent))
from doi_signposting.fetch import process_record, expand_zip


# combined test SignPosting + RO-Crate

lks = process_record('10.5281/zenodo.5753092')
print('lks',lks)
fl = None
for l in lks:
    if 'ro-crate-metadata.json' in l['href']:
        fl = process_rocrate(l['href'],'dummy')
        break
print(fl)

# DOI Signposting

[FAIR Signposting](https://signposting.org/FAIR) hosts a recipe that repositories can follow to implement Signposting, a lightweight yet powerful approach to increase the FAIRness of scholarly objects. The recipe has been implemented by various [early adopters](https://signposting.org/adopters/), amongst them are Zenodo, Dataverse, DSpace.

Signposting enables soilwise to understand which actual files are available as part of the deposit. Aditional metadata files can be discovered which improve the findability of the resource.

This augmenter follows the signposting recipe to extract additional metadata from a DOI. 

For zip files, the augmenter extracts the contents of the zip. The contents of a zip is included as a json array of {"file":"data.csv", "size":"12k"}

## Scripts

`fetch.py` Run the augmenter
- Set database connection from environment (.env).
- python fetch.py

`which-servers.py` extracts for each doi-prefix, if a record in that prefix supports signposting, to prevent testing signposting on servers which do not support it (elsevier does not support it, but we have 5000 elsevier records in our database)

`test.py` tests a number of cases:
- signposting using json
- signposting using text
- signposting using response headers
- signposting using embedded &lt;link element&gt;

## Limitations

- Various repositories have recently introduced bot-blocking agencies, to prevent high traffic from llm-spiders, our python script are also considered as a bot
- Some doi prefixes do not link to a single repository, but to a range of repositories, so verifying if signposting works for a single doi in that range, does not mean other doi's in that range support signposting, an example is https://doi.org/10.57033/KFU.JRU-2025-0043

## Potential improvements
- run as threads, clustered by server (doi-prefix)

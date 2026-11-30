# Historical vs. Latest-State Joins: Bridge Table Perspective

## 1. What Does the Bridge Table Do?

The `silver.repo_language` table is a bridge table connecting **repositories** (`silver.repo`) with **programming languages** (`silver.language`). Because a single repository can contain multiple languages, one repository maps to multiple records in the bridge table, each assigned a proportional weightage.

**Example (`Repository ID: 452221115`):**
- **Python** — Weightage: `0.60`
- **SQL** — Weightage: `0.25`
- **Shell** — Weightage: `0.15`

To track how a repository's language composition evolves over time (SCD Type 2 behavior), the bridge table maintains historical metadata:
- `valid_from_timestamp`
- `valid_to_timestamp`
- `is_active`
- `is_deleted`

---

## 2. Historical Join: Using Bridge Table Validity

In a historical join, the commit timestamp (`committed_at`) is used to resolve which language mappings were active at the exact time the commit occurred.

```sql
join silver.repo_language br
    on r.repo_id = br.repo_id
    and c.committed_at >= br.valid_from_timestamp
    and c.committed_at < br.valid_to_timestamp
```

### How It Works
1. Join commits (`silver.commits`) with the repository dimension (`silver.repo`) using `repo_sk` to get the repository version corresponding to the commit's event time.
2. Use `repo_id` to locate matching records in `silver.repo_language`.
3. Filter by `committed_at` against `valid_from_timestamp` and `valid_to_timestamp` to isolate the snapshot valid at commit time.

> **In simple terms:** Each commit is joined with the corresponding repo version and then attributed to the language distribution that existed when that commit was actually made.

- **Total Weighted Commit Result:** `4544.000000000137`

---

## 3. Latest-State Join: Using Active Bridge Records

In a latest-state join, historical validity windows are bypassed in favor of filtering solely for the currently active bridge records.

```sql
join silver.repo_language br
    on r.repo_id = br.repo_id
    and br.is_active = TRUE
```

### How It Works
1. Join commits with the repository using `repo_id` and filter `r.is_active = TRUE` for the latest repository version.
2. Filter the bridge table using `br.is_active = TRUE`.
3. Apply the repository's current language distribution retroactively across all commits.

> **In simple terms:** Every historical commit is joined with the latest repo version and also inherits the repository's current language distribution, regardless of when the commit happened.

- **Total Weighted Commit Result:** `4544.00000000215`

---

## 4. Key Differences

| Feature | Historical Bridge Join | Latest-State Bridge Join |
| :--- | :--- | :--- |
| **Join Condition** | Validity timestamps (`valid_from` / `valid_to`) | Active flag (`is_active = TRUE`) |
| **Mappings Retrieved** | Point-in-time historical language mappings | Current active language mappings only |
| **Distribution Behavior** | Varies across commits as the repo evolves | Uniformly applies current distribution to all commits |
| **Historical Context** | Preserved | Ignored / Overwritten |

---

## 5. Key Observation

The exact total commit count for the `dlt` repository (`repo_id = 452221115`) is **4,544**, and both join strategies yield virtually identical total weighted sums (differing only due to floating-point precision on weights summing to `1.0`):
- **Historical Join:** `4544.000000000137`
- **Latest-State Join:** `4544.00000000215`

However, **identical totals do not mean identical distributions**. While the sum across all languages remains `4,544`, the breakdown *per language* will shift significantly if a repository transitioned from one primary language to another over its lifecycle.

If we had `repo_sk` in the bridge table, the join would have been simpler and we could join directly on the surrogate key. Since we only have natural keys and validity timestamps on the bridge table, we join using the natural key and event timestamp—which also keeps repository dimension history and language composition history independently decoupled.

---

## 6. Why a Bridge Table Is Needed for Repositories and Languages

In dimensional modeling (star/snowflake schemas), a **bridge table** is needed between `Repository` and `Language` for four primary reasons:

1. **Resolving Many-to-Many (M:N) Relationships:** A single repository uses multiple programming languages, and a single programming language is used across many repositories. Relational fact and dimension tables cannot directly model M:N relationships cleanly without duplicating rows or violating normalization.
2. **Preventing Fan-Out / Double Counting:** If you join a `commits` fact table directly to a multi-row language table without a weighted bridge table, a repository with multiple languages would multiply commit counts across rows. The bridge table stores fractional weights summing to `1.0` so aggregated commit totals remain accurate (`4,544`).
3. **Storing Relationship-Specific Attributes:** Attributes like `weightage` belong neither to the repository alone nor to the language alone—they describe the *intersection* of the two.
4. **Decoupling Slowly Changing Dimensions (SCD Type 2):** Repository metadata (`silver.repo`) and language weightage composition (`silver.repo_language`) evolve independently. A temporal bridge table tracks changes in language ratios without forcing new surrogate keys (`repo_sk`) in `silver.repo` for every language composition change.

---

## 7. SQL Queries

### Historical Join (Time-Based Bridge Join)

```sql
with cte as (
    select
        c.commit_sha,
        r.repo_sk,
        r.repo_id,
        br.weightage,
        l.language_name,
        l.language_description
    from silver.commits c
    join silver.repo r
        on c.repo_sk = r.repo_sk -- join fact to dim using surrogate key - this gives me the repo version corresponding to fact time
    join silver.repo_language br
        on r.repo_id = br.repo_id
        and c.committed_at >= br.valid_from_timestamp
        and c.committed_at < br.valid_to_timestamp
    join silver.language l
        on br.language = l.language_name
    where r.name = 'dlt'
)
select sum(weightage) from cte; -- 4544.000000000137
```

### Latest-State Join (Active Bridge Join)

```sql
with cte as (
    select
        c.commit_sha,
        r.repo_sk,
        r.repo_id,
        br.weightage,
        l.language_name,
        l.language_description
    from silver.commits c
    join silver.repo r
        on c.repo_id = r.repo_id -- join fact to dim using natural keys
        and r.is_active = TRUE -- getting the latest state only
    join silver.repo_language br
        on r.repo_id = br.repo_id
        and br.is_active = TRUE -- getting the latest state only
    join silver.language l
        on br.language = l.language_name
    where r.name = 'dlt'
)
select sum(weightage) from cte; -- this weightage is 4544.00000000215
```

---

## 8. Summary Takeaway

The `silver.repo_language` bridge table is more than a static lookup—it captures the evolving relationship between repositories and programming languages:
- Use `valid_from_timestamp` and `valid_to_timestamp` for **accurate historical trend analysis**.
- Use `is_active = TRUE` when you intentionally want to **restate history through the lens of the current tech stack**.
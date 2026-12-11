// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Tunables for Parquet file I/O used by `ArrowReader`.

use typed_builder::TypedBuilder;

use super::{
    DEFAULT_RANGE_COALESCE_BYTES, DEFAULT_RANGE_FETCH_CONCURRENCY, MAX_METADATA_PREFETCH_SIZE,
    METADATA_PREFETCH_FILE_SIZE_RATIO, MIN_METADATA_PREFETCH_SIZE,
};

/// Options for tuning Parquet file I/O.
#[derive(Clone, Copy, Debug, TypedBuilder)]
#[builder(field_defaults(setter(prefix = "with_")))]
pub(crate) struct ParquetReadOptions {
    /// Fixed number of bytes to prefetch for parsing the Parquet metadata.
    ///
    /// This hint can help reduce the number of fetch requests. For more details see the
    /// [ParquetMetaDataReader documentation](https://docs.rs/parquet/latest/parquet/file/metadata/struct.ParquetMetaDataReader.html#method.with_prefetch_hint).
    ///
    /// Defaults to `None`, which sizes the prefetch from the file size instead; see
    /// [`Self::metadata_prefetch_size`].
    #[builder(default)]
    pub(crate) metadata_size_hint: Option<usize>,
    /// Gap threshold for merging nearby byte ranges into a single request.
    /// Ranges with gaps smaller than this value will be coalesced.
    ///
    /// Defaults to 1 MiB, matching object_store's `OBJECT_STORE_COALESCE_DEFAULT`.
    #[builder(default = DEFAULT_RANGE_COALESCE_BYTES)]
    pub(crate) range_coalesce_bytes: u64,
    /// Maximum number of merged byte ranges to fetch concurrently.
    ///
    /// Defaults to 10, matching object_store's `OBJECT_STORE_COALESCE_PARALLEL`.
    #[builder(default = DEFAULT_RANGE_FETCH_CONCURRENCY)]
    pub(crate) range_fetch_concurrency: usize,
    /// Whether to load the page index (column index and offset index) together with the
    /// Parquet footer. Files without a page index are still read.
    ///
    /// Only page-level row selection uses it, so the scan sets this per file; see
    /// `FileScanTaskReader::process`.
    #[builder(default = false)]
    pub(crate) preload_page_index: bool,
}

impl ParquetReadOptions {
    /// Number of bytes to fetch from the end of a `file_size`-byte Parquet file when reading
    /// its metadata. A fixed `metadata_size_hint` wins; otherwise the size follows the file
    /// size (see [`file_size_based_prefetch_size`]).
    pub(crate) fn metadata_prefetch_size(&self, file_size: u64) -> usize {
        self.metadata_size_hint
            .unwrap_or_else(|| file_size_based_prefetch_size(file_size))
    }

    pub(crate) fn range_coalesce_bytes(&self) -> u64 {
        self.range_coalesce_bytes
    }

    pub(crate) fn range_fetch_concurrency(&self) -> usize {
        self.range_fetch_concurrency
    }

    pub(crate) fn preload_page_index(&self) -> bool {
        self.preload_page_index
    }
}

/// Footer prefetch size estimated from the file size, as DuckDB does: 1/1000th of the
/// file, clamped to 64 KiB..=256 KiB and rounded up to a power of two.
///
/// Small files get a small read instead of a fixed large one, at the cost of a second
/// request when the footer is bigger than the estimate (e.g. wide tables in small files).
/// The result may exceed `file_size`; parquet-rs then reads the whole file.
fn file_size_based_prefetch_size(file_size: u64) -> usize {
    let estimate = (file_size / METADATA_PREFETCH_FILE_SIZE_RATIO)
        .clamp(MIN_METADATA_PREFETCH_SIZE, MAX_METADATA_PREFETCH_SIZE)
        .next_power_of_two();
    // At most MAX_METADATA_PREFETCH_SIZE (256 KiB), so this cannot truncate.
    estimate as usize
}

#[cfg(test)]
mod tests {
    use super::{ParquetReadOptions, file_size_based_prefetch_size};

    const KIB: usize = 1024;

    #[test]
    fn test_file_size_based_prefetch_size() {
        let cases: [(u64, usize); 9] = [
            // Up to ~65 MB the estimate is under the 64 KiB floor.
            (0, 64 * KIB),
            (1024, 64 * KIB),
            (10_000_000, 64 * KIB),
            (65_536_000, 64 * KIB),
            // Just above a power of two rounds up to the next one.
            (65_537_000, 128 * KIB),
            (131_072_000, 128 * KIB),
            (131_073_000, 256 * KIB),
            // Above ~131 MB the estimate hits the 256 KiB cap.
            (1_000_000_000, 256 * KIB),
            (u64::MAX, 256 * KIB),
        ];
        for (file_size, expected) in cases {
            assert_eq!(
                file_size_based_prefetch_size(file_size),
                expected,
                "file_size = {file_size}"
            );
        }
    }

    #[test]
    fn test_metadata_prefetch_size_defaults_to_file_size_based() {
        let options = ParquetReadOptions::builder().build();
        assert_eq!(options.metadata_prefetch_size(1024), 64 * KIB);
        assert_eq!(options.metadata_prefetch_size(100_000_000), 128 * KIB);
    }

    #[test]
    fn test_metadata_prefetch_size_fixed_hint_overrides() {
        let options = ParquetReadOptions::builder()
            .with_metadata_size_hint(Some(512 * KIB))
            .build();
        assert_eq!(options.metadata_prefetch_size(1024), 512 * KIB);
        assert_eq!(options.metadata_prefetch_size(1_000_000_000), 512 * KIB);
    }
}

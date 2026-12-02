using Microsoft.Win32.SafeHandles;
using System.Buffers.Binary;
using System.Globalization;

namespace AdaptiveStorageEngine;

public static partial class Engine
{
    private static readonly string DatabaseBackupBaseName = Path.GetFileNameWithoutExtension(DatabaseFileName) + "-backup";

    internal static bool IsDatabaseBackupPath(string fullPath, StringComparison comparison)
    {
        if (!string.Equals(Path.GetDirectoryName(fullPath), Path.GetDirectoryName(Path.GetFullPath(DatabaseFileName)), comparison) ||
            !string.Equals(Path.GetExtension(fullPath), Path.GetExtension(DatabaseFileName), comparison))
            return false;

        string name = Path.GetFileNameWithoutExtension(fullPath);
        return string.Equals(name, DatabaseBackupBaseName, comparison) || name.StartsWith(DatabaseBackupBaseName + "-", comparison);
    }

    private static async Task<object> VerifyAsync(ulong id, CancellationToken cancellationToken = default)
    {
        var report = new VerifyReport();
        await MetadataLock.WaitAsync(cancellationToken);
        try
        {
            VerifyPlan plan;
            using (SafeFileHandle input = File.OpenHandle(DatabaseFileName, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
            {
                plan = InspectDatabase(input, metadataDirty ? metadata : null, report, cancellationToken);
            }

            if (report.NeedsRepair)
            {
                // Se o backup ou a substituição falhar, o encerramento não pode regravar a base.
                metadataAvailable = false;
                await ApplyVerifyRepairAsync(plan, report, cancellationToken);
                metadataDirty = false;
            }

            metadata = plan.Tables;
            metadata.freePageIntervals.Rebuild(metadata.tombstoneTable);
            metadataAvailable = true;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidDataException or OverflowException or ArgumentException)
        {
            metadataAvailable = false;
            report.Unresolved.Add($"Não foi possível concluir o VERIFY de '{DatabaseFileName}'. {exception.Message}");
        }
        finally
        {
            MetadataLock.Release();
        }
        return report.ToResponse(id);
    }

    private static VerifyPlan InspectDatabase(SafeFileHandle input, Metadata? pending, VerifyReport report, CancellationToken cancellationToken)
    {
        long length = RandomAccess.GetLength(input);
        ulong pageCount = (ulong)(length / PageSize);
        report.PageCount = pageCount;
        report.PartialPages = length % PageSize == 0 ? 0 : 1;
        if (pageCount == 0)
            throw new InvalidDataException("O arquivo não contém uma página de cabeçalho completa.");

        byte[] buffer = new byte[PageSize];
        ReadVerifyBytes(input, 0, buffer);
        Metadata header = DecodeMetadataHeader(buffer);
        var catalogPages = new HashSet<ulong>();
        var entries = new List<KeyValuePair<ulong, ulong>>();
        var oldTombstones = new List<ulong>();
        InspectCatalog(input, pageCount, header.pageTablePageId, header.pageTableSize, "pageTable", PageTableEntrySize, buffer,
            catalogPages, report, pending is null ? (first, second) => entries.Add(new(first, second)) : null);
        InspectCatalog(input, pageCount, header.tombstoneTablePageId, header.tombstoneTableSize, "tombstoneTable", TombstoneEntrySize, buffer,
            catalogPages, report, pending is null ? (first, _) => oldTombstones.Add(first) : null);

        var dataPages = new Dictionary<ulong, DataPageHeader>();
        for (ulong pageId = 1; pageId < pageCount; pageId++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (catalogPages.Contains(pageId))
                continue;
            ReadVerifyBytes(input, pageId, buffer.AsSpan(0, DataPageHeader.Size));
            if (DataPageHeader.TryRead(buffer, out DataPageHeader dataPage))
                dataPages.Add(pageId, dataPage);
        }

        var listedFree = new HashSet<ulong>();
        ulong previous = 0;
        IEnumerable<ulong> freeEntries = pending is null ? oldTombstones : pending.tombstoneTable;
        foreach (ulong pageId in freeEntries)
        {
            if (pageId == 0 || pageId >= pageCount || catalogPages.Contains(pageId) || !listedFree.Add(pageId))
                report.InvalidTombstones++;
            if (pageId < previous)
                report.UnsortedTombstones++;
            previous = pageId;
        }

        var indexed = new Dictionary<ulong, ulong>();
        var active = new HashSet<ulong>();
        var preserved = new HashSet<ulong>();
        var conflictingStarts = new HashSet<ulong>();
        IEnumerable<KeyValuePair<ulong, ulong>> indexedEntries = pending is null ? entries : pending.pageTable;
        foreach (var (key, firstPageId) in indexedEntries)
        {
            if (!dataPages.TryGetValue(firstPageId, out DataPageHeader first))
            {
                report.InvalidIndexEntries++;
                if (firstPageId == 0 || firstPageId >= pageCount || catalogPages.Contains(firstPageId))
                    report.UnavailableIndexStarts++;
                else
                    report.InvalidPageHeaders.Add(firstPageId);
                continue;
            }
            if (first.Key != key || first.FirstPageId != firstPageId || first.Index != 0)
            {
                report.InvalidIndexEntries++;
                conflictingStarts.Add(firstPageId);
                continue;
            }

            List<ulong>? chain = InspectValueChain(firstPageId, dataPages, pageCount, report);
            if (chain is null)
            {
                report.InvalidIndexEntries++;
                continue;
            }

            if (!indexed.TryAdd(key, firstPageId))
            {
                report.InvalidIndexEntries++;
                continue;
            }
            active.UnionWith(chain);
        }
        report.SharedPages.UnionWith(conflictingStarts.Where(active.Contains));

        RecoverOwnedValues(dataPages, pageCount, indexed, active, preserved, report);
        report.UnresolvedPages = preserved.Count;

        var free = new List<ulong>();
        var pagesToRetire = new List<ulong>();
        for (ulong pageId = 1; pageId < pageCount; pageId++)
        {
            if (catalogPages.Contains(pageId))
                continue;
            bool inUse = active.Contains(pageId) || preserved.Contains(pageId);
            bool isListedFree = listedFree.Contains(pageId);
            if (inUse)
            {
                if (isListedFree)
                    report.ConflictingTombstones++;
                continue;
            }

            if (!isListedFree)
                report.MissingTombstones++;
            if (dataPages.TryGetValue(pageId, out DataPageHeader headerPage))
            {
                if (headerPage.NextPageId == 0 || headerPage.NextPageId >= pageCount)
                    report.AbruptPages.Add(pageId);
                if (!dataPages.TryGetValue(headerPage.FirstPageId, out DataPageHeader root) ||
                    root.Index != 0 || root.FirstPageId != headerPage.FirstPageId || root.Key != headerPage.Key)
                {
                    report.InvalidPageHeaders.Add(pageId);
                    report.BrokenChains.Add(headerPage.FirstPageId);
                }
                pagesToRetire.Add(pageId);
            }
            free.Add(pageId);
        }
        report.ScheduledRetirements = pagesToRetire.Count;
        free.Sort();

        var tables = new Metadata
        {
            pageTablePageId = header.pageTablePageId,
            pageTableSize = (uint)indexed.Count,
            tombstoneTablePageId = header.tombstoneTablePageId,
            tombstoneTableSize = (uint)free.Count,
            pageTable = indexed,
            tombstoneTable = free
        };
        return new VerifyPlan(pageCount, tables, catalogPages, pagesToRetire);
    }

    private static void InspectCatalog(SafeFileHandle input, ulong pageCount, ulong firstPageId, uint entries, string name, int entrySize,
        byte[] buffer, HashSet<ulong> catalogPages, VerifyReport report, Action<ulong, ulong>? readEntry)
    {
        int capacity = (PageSize - Page.HeaderSize) / entrySize;
        ulong current = firstPageId;
        uint remaining = entries;
        var chain = new HashSet<ulong>();
        while (true)
        {
            if (current == 0 || current >= pageCount || catalogPages.Contains(current))
            {
                if (chain.Contains(current))
                    report.CyclePages.Add(current);
                report.CatalogErrors.Add($"A {name} aponta para uma página inválida, repetida ou compartilhada ({current}).");
                break;
            }

            ReadVerifyBytes(input, current, buffer);
            if (DataPageHeader.TryRead(buffer, out _))
            {
                report.CatalogErrors.Add($"A {name} aponta para uma página de valor ({current}).");
                break;
            }
            catalogPages.Add(current);
            chain.Add(current);

            int count = (int)Math.Min(remaining, (uint)capacity);
            if (readEntry is not null)
            {
                for (int index = 0; index < count; index++)
                {
                    int offset = Page.HeaderSize + index * entrySize;
                    ulong first = BinaryPrimitives.ReadUInt64LittleEndian(buffer.AsSpan(offset));
                    ulong second = entrySize == PageTableEntrySize ? BinaryPrimitives.ReadUInt64LittleEndian(buffer.AsSpan(offset + 8)) : 0;
                    readEntry(first, second);
                }
            }
            remaining -= (uint)count;

            ulong next = BinaryPrimitives.ReadUInt64LittleEndian(buffer);
            if (next == current)
                break;
            if (next == 0 || next >= pageCount)
                report.AbruptPages.Add(current);
            current = next;
        }
        if (remaining > 0)
            report.CatalogErrors.Add($"A {name} termina sem espaço para {remaining} entrada(s) declarada(s) no cabeçalho.");
    }

    private static List<ulong>? InspectValueChain(ulong firstPageId, IReadOnlyDictionary<ulong, DataPageHeader> candidates,
        ulong pageCount, VerifyReport report)
    {
        var chain = new List<ulong>();
        var seen = new HashSet<ulong>();
        DataPageHeader first = candidates[firstPageId];
        ulong current = firstPageId;
        for (uint index = 0; ; index++)
        {
            DataPageHeader header = candidates[current];
            if (!header.BelongsTo(first, firstPageId, index))
            {
                report.InvalidPageHeaders.Add(current);
                break;
            }
            chain.Add(current);
            seen.Add(current);

            ulong next = header.NextPageId;
            if (next == current)
            {
                if (index == header.PageCount - 1)
                    return chain;
                report.AbruptPages.Add(current);
                break;
            }
            if (next == 0 || next >= pageCount)
            {
                report.AbruptPages.Add(current);
                break;
            }
            if (seen.Contains(next))
            {
                report.CyclePages.Add(current);
                break;
            }
            if (!candidates.ContainsKey(next) || index == header.PageCount - 1)
            {
                report.InvalidPageHeaders.Add(current);
                break;
            }
            current = next;
        }
        report.BrokenChains.Add(firstPageId);
        return null;
    }

    private static void RecoverOwnedValues(Dictionary<ulong, DataPageHeader> dataPages, ulong pageCount,
        Dictionary<ulong, ulong> indexed, HashSet<ulong> active, HashSet<ulong> preserved, VerifyReport report)
    {
        var byKey = new Dictionary<ulong, List<List<ulong>>>();
        foreach (var (pageId, header) in dataPages)
        {
            if (active.Contains(pageId) || header.FirstPageId != pageId || header.Index != 0)
                continue;
            List<ulong>? chain = InspectValueChain(pageId, dataPages, pageCount, report);
            if (chain is null)
                continue;

            report.UnindexedStarts++;
            report.UnindexedPages.UnionWith(chain);
            if (!byKey.TryGetValue(header.Key, out var chains))
            {
                chains = [];
                byKey.Add(header.Key, chains);
            }
            chains.Add(chain);
        }

        foreach (var (key, chains) in byKey)
        {
            if (chains.Count == 1 && indexed.TryAdd(key, chains[0][0]))
            {
                report.RecoverableKeys++;
                active.UnionWith(chains[0]);
                continue;
            }
            report.AmbiguousKeys++;
            foreach (List<ulong> chain in chains)
                preserved.UnionWith(chain);
        }
    }

    private static void ReadVerifyBytes(SafeFileHandle input, ulong pageId, Span<byte> destination)
    {
        long offset = checked((long)pageId * PageSize);
        while (!destination.IsEmpty)
        {
            int read = RandomAccess.Read(input, destination, offset);
            if (read == 0)
                throw new InvalidDataException($"A página {pageId} terminou durante a leitura.");
            destination = destination[read..];
            offset += read;
        }
    }

    private static async Task ApplyVerifyRepairAsync(VerifyPlan plan, VerifyReport report, CancellationToken cancellationToken)
    {
        string original = Path.GetFullPath(DatabaseFileName);
        string temporaryBackup = original + ".backup-" + Guid.NewGuid().ToString("N") + ".tmp";
        string candidate = original + "." + Guid.NewGuid().ToString("N") + ".tmp";
        ClosePageFileHandle();

        try
        {
            // Publica o backup antes de alterar qualquer página da cópia de reparo.
            File.Copy(original, temporaryBackup);
            string backup = PublishVerifyBackup(temporaryBackup, original);
            report.BackupFile = Path.GetFileName(backup);

            File.Copy(backup, candidate);
            Metadata tables = plan.Tables;
            tables.tombstoneTable.AddRange(plan.CatalogPages);
            tables.tombstoneTable.Sort();
            tables.tombstoneTableSize = (uint)tables.tombstoneTable.Count;
            int indexPages = GetRequiredTablePageCount(tables.pageTableSize, PageTableEntrySize);
            int freePages = GetRequiredTablePageCount(tables.tombstoneTableSize, TombstoneEntrySize);
            var indexIds = Enumerable.Range(0, indexPages).Select(i => plan.PageCount + (ulong)i).ToList();
            var freeIds = Enumerable.Range(0, freePages).Select(i => plan.PageCount + (ulong)indexPages + (ulong)i).ToList();
            tables.pageTablePageId = indexIds[0];
            tables.tombstoneTablePageId = freeIds[0];

            using (SafeFileHandle output = File.OpenHandle(candidate, FileMode.Open, FileAccess.ReadWrite, FileShare.None, FileOptions.Asynchronous))
            {
                long wholePagesLength = checked((long)plan.PageCount * PageSize);
                RandomAccess.SetLength(output, wholePagesLength);
                RandomAccess.SetLength(output, checked((long)(freeIds[^1] + 1) * PageSize));
                byte[] clearedPointer = new byte[Page.HeaderSize];
                foreach (ulong pageId in plan.PagesToRetire)
                    await RandomAccess.WriteAsync(output, clearedPointer, checked((long)pageId * PageSize), cancellationToken);
                await WritePageTableAsync(output, tables, indexIds, cancellationToken);
                await WriteTombstoneTableAsync(output, tables, freeIds, cancellationToken);
                await WriteMetadataHeaderAsync(output, tables, cancellationToken);
                RandomAccess.FlushToDisk(output);
                // O original só é trocado se a nova estrutura passar pela mesma verificação.
                var repaired = new VerifyReport();
                InspectDatabase(output, null, repaired, cancellationToken);
                if (repaired.NeedsRepair)
                    throw new InvalidDataException("A cópia reparada ainda contém inconsistências nos metadados.");
            }

            File.Replace(candidate, original, null);
            report.RepairApplied = true;
            report.ReclaimedCatalogPages = plan.CatalogPages.Count;
        }
        finally
        {
            DeleteVerifyTemporaryFile(candidate);
            DeleteVerifyTemporaryFile(temporaryBackup);
        }
    }

    private static string PublishVerifyBackup(string temporaryBackup, string original)
    {
        string directory = Path.GetDirectoryName(original)!;
        string extension = Path.GetExtension(original);
        string timestamp = DateTime.Now.ToString("yyyy-MM-dd_HH-mm-ss-fff", CultureInfo.InvariantCulture);
        for (int attempt = 0; ; attempt++)
        {
            string suffix = attempt == 0 ? "" : "-" + attempt.ToString(CultureInfo.InvariantCulture);
            string backup = Path.Combine(directory, $"{DatabaseBackupBaseName}-{timestamp}{suffix}{extension}");
            try
            {
                File.Move(temporaryBackup, backup);
                return backup;
            }
            catch (IOException) when (File.Exists(backup))
            {
                // Um backup publicado permanece disponível. Tenta outro nome.
            }
        }
    }

    private static void DeleteVerifyTemporaryFile(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // A falha de limpeza não altera o resultado do reparo nem substitui seu diagnóstico.
        }
    }

    private sealed record VerifyPlan(ulong PageCount, Metadata Tables, HashSet<ulong> CatalogPages, List<ulong> PagesToRetire);

    private sealed class VerifyReport
    {
        public ulong PageCount;
        public int PartialPages;
        public int InvalidIndexEntries;
        public int UnavailableIndexStarts;
        public int InvalidTombstones;
        public int UnsortedTombstones;
        public int ConflictingTombstones;
        public int MissingTombstones;
        public int UnindexedStarts;
        public int AmbiguousKeys;
        public int UnresolvedPages;
        public int RecoverableKeys;
        public int ReclaimedCatalogPages;
        public int ScheduledRetirements;
        public bool RepairApplied;
        public string? BackupFile;
        public readonly List<string> CatalogErrors = [];
        public readonly List<string> Unresolved = [];
        public readonly HashSet<ulong> AbruptPages = [];
        public readonly HashSet<ulong> CyclePages = [];
        public readonly HashSet<ulong> InvalidPageHeaders = [];
        public readonly HashSet<ulong> BrokenChains = [];
        public readonly HashSet<ulong> SharedPages = [];
        public readonly HashSet<ulong> UnindexedPages = [];

        public bool NeedsRepair => PartialPages > 0 || CatalogErrors.Count > 0 || InvalidIndexEntries > 0 ||
            InvalidTombstones > 0 || UnsortedTombstones > 0 || ConflictingTombstones > 0 ||
            MissingTombstones > 0 || RecoverableKeys > 0 || ScheduledRetirements > 0;

        public object ToResponse(ulong id)
        {
            var issues = new List<string>(CatalogErrors);
            AddCount(issues, PartialPages, "página(s) incompleta(s) no fim do arquivo");
            AddCount(issues, AbruptPages.Count, "página(s) com término abrupto");
            AddCount(issues, BrokenChains.Count, "cadeia(s) de valor quebrada(s)");
            AddCount(issues, CyclePages.Count, "página(s) com ciclo inválido");
            AddCount(issues, InvalidPageHeaders.Count, "página(s) com cabeçalho ou vínculo incompatível");
            AddCount(issues, SharedPages.Count, "página(s) compartilhada(s) por entradas do índice");
            AddCount(issues, InvalidIndexEntries, "entrada(s) inválida(s) na pageTable");
            AddCount(issues, UnavailableIndexStarts, "entrada(s) do índice com página inicial indisponível");
            AddCount(issues, InvalidTombstones, "entrada(s) inválida(s) ou repetida(s) na tombstoneTable");
            AddCount(issues, UnsortedTombstones, "entrada(s) fora de ordem na tombstoneTable");
            AddCount(issues, ConflictingTombstones, "página(s) em uso marcadas como livres");
            AddCount(issues, UnindexedStarts, "cadeia(s) intacta(s) sem entrada válida na pageTable");
            AddCount(issues, MissingTombstones, "página(s) consideradas livres ausentes da tombstoneTable");
            AddCount(issues, ScheduledRetirements, "página(s) livres com marca de valor ativo");

            if (UnresolvedPages > 0 && AmbiguousKeys > 0)
                Unresolved.Add("Cadeias com identidade ambígua foram preservadas sem atribuir uma chave.");
            if (CatalogErrors.Count > 0)
                Unresolved.Add("Entradas que existiam somente em trechos ilegíveis das tabelas podem não ter sido recuperadas.");
            if (BrokenChains.Count > 0)
                Unresolved.Add("O conteúdo perdido das cadeias quebradas não pôde ser reconstruído.");
            if (UnavailableIndexStarts > 0)
                Unresolved.Add("Uma entrada com referência inválida só pode ser reconstruída se houver uma cadeia intacta que identifique a chave.");

            var actions = new List<string>();
            if (RepairApplied)
            {
                actions.Add($"Backup criado em '{BackupFile}'. As tabelas foram reconstruídas.");
                AddCount(actions, RecoverableKeys, "chave(s) recuperada(s) na pageTable");
                AddCount(actions, MissingTombstones, "página(s) adicionada(s) à tombstoneTable");
                AddCount(actions, ReclaimedCatalogPages, "página(s) das tabelas antigas reaproveitáveis");
                AddCount(actions, PartialPages, "página(s) incompleta(s) removida(s) da base reparada");
            }

            bool ok = issues.Count == 0 && Unresolved.Count == 0;
            string[] noRepair = BackupFile is null
                ? ["Nenhuma ação corretiva foi aplicada."]
                : [$"Backup criado em '{BackupFile}'. Nenhuma ação corretiva foi aplicada ao arquivo original."];
            string status = ok ? "ok" : string.Join(" ", issues
                .Concat(actions.Count == 0 ? noRepair : actions)
                .Concat(Unresolved));
            return new
            {
                id, status,
                pages_checked = PageCount,
                partial_pages = PartialPages,
                abrupt_endings = AbruptPages.Count,
                abrupt_page_ids = AbruptPages.Order().Take(10).ToArray(),
                broken_chains = BrokenChains.Count,
                cycles = CyclePages.Count,
                invalid_page_headers = InvalidPageHeaders.Count,
                shared_pages = SharedPages.Count,
                catalog_errors = CatalogErrors.Count,
                invalid_index_entries = InvalidIndexEntries,
                unavailable_index_starts = UnavailableIndexStarts,
                invalid_tombstones = InvalidTombstones,
                unsorted_tombstones = UnsortedTombstones,
                conflicting_tombstones = ConflictingTombstones,
                unindexed_chain_starts = UnindexedStarts,
                pages_missing_from_page_table = UnindexedPages.Count,
                pages_missing_from_tombstone_table = MissingTombstones,
                ambiguous_keys = AmbiguousKeys,
                unresolved_pages = UnresolvedPages,
                recovered_keys = RepairApplied ? RecoverableKeys : 0,
                pages_added_to_tombstones = RepairApplied ? MissingTombstones + ReclaimedCatalogPages : 0,
                repair_applied = RepairApplied,
                backup_file = BackupFile,
                issues, actions, unresolved = Unresolved
            };
        }

        private static void AddCount(List<string> messages, int count, string description)
        {
            if (count > 0)
                messages.Add($"{count} {description}.");
        }

    }

}

using System.Globalization;

namespace AdaptiveStorageEngine;

internal sealed partial class PageStore
{
    internal bool IsBackupPath(string fullPath, StringComparison comparison)
    {
        if (!string.Equals(Path.GetDirectoryName(fullPath), Path.GetDirectoryName(filePath), comparison) ||
            !string.Equals(Path.GetExtension(fullPath), Path.GetExtension(filePath), comparison))
            return false;

        string name = Path.GetFileNameWithoutExtension(fullPath);
        string backupName = Path.GetFileNameWithoutExtension(filePath) + "-backup";
        return string.Equals(name, backupName, comparison) || name.StartsWith(backupName + "-", comparison);
    }

    internal PageStore OpenInspection() => new(filePath, 0, readOnly: true);

    // Verificações precisam ler os bytes físicos sem consultar nem preencher caches.
    internal void ReadInspectionBytes(ulong pageId, Span<byte> destination)
    {
        io.Wait();
        try
        {
            long offset = Offset(pageId);
            while (!destination.IsEmpty)
            {
                int read = RandomAccess.Read(GetHandle(), destination, offset);
                if (read == 0)
                    throw new InvalidDataException($"A página {pageId} terminou durante a leitura.");
                destination = destination[read..];
                offset += read;
            }
        }
        finally { io.Release(); }
    }

    internal void ResizeInspectionCopy(ulong pageCount)
    {
        io.Wait();
        try { RandomAccess.SetLength(GetHandle(), Offset(pageCount)); }
        finally { io.Release(); }
    }

    internal void FlushToDisk()
    {
        io.Wait();
        try { RandomAccess.FlushToDisk(GetHandle()); }
        finally { io.Release(); }
    }

    internal async Task WriteRepairedTablesAsync(Metadata tables, ulong completePages, List<ulong> retiredPages,
        CancellationToken cancellationToken)
    {
        int indexCount = GetRequiredTablePageCount(tables.pageTableSize, PageTableEntrySize);
        int freeCount = GetRequiredTablePageCount(tables.tombstoneTableSize, TombstoneEntrySize);
        ResizeInspectionCopy(completePages);
        ulong first = AppendPages(checked(indexCount + freeCount));
        var indexIds = new List<ulong>(indexCount);
        var freeIds = new List<ulong>(freeCount);
        for (int index = 0; index < indexCount; index++)
            indexIds.Add(first + (ulong)index);
        for (int index = 0; index < freeCount; index++)
            freeIds.Add(first + (ulong)indexCount + (ulong)index);
        tables.pageTablePageId = indexIds[0];
        tables.tombstoneTablePageId = freeIds[0];
        foreach (ulong id in retiredPages)
            await ClearPagePointerAsync(id, cancellationToken);
        await WriteTablesAsync(tables, indexIds, freeIds, cancellationToken);
        FlushToDisk();
    }

    internal async Task ReplaceWithRepairAsync(Action<string> backupCreated, Func<PageStore, Task> repair)
    {
        string temporaryBackup = filePath + ".backup-" + Guid.NewGuid().ToString("N") + ".tmp";
        string candidate = filePath + "." + Guid.NewGuid().ToString("N") + ".tmp";
        Close();
        try
        {
            File.Copy(filePath, temporaryBackup);
            string backup = PublishBackup(temporaryBackup);
            backupCreated(Path.GetFileName(backup));

            File.Copy(backup, candidate);
            using (var staged = new PageStore(candidate, 0))
                await repair(staged);
            File.Replace(candidate, filePath, null);
        }
        finally
        {
            DeleteTemporaryFile(candidate);
            DeleteTemporaryFile(temporaryBackup);
        }
    }

    private string PublishBackup(string temporaryBackup)
    {
        string directory = Path.GetDirectoryName(filePath)!;
        string name = Path.GetFileNameWithoutExtension(filePath) + "-backup";
        string extension = Path.GetExtension(filePath);
        string timestamp = DateTime.Now.ToString("yyyy-MM-dd_HH-mm-ss-fff", CultureInfo.InvariantCulture);
        for (int attempt = 0; ; attempt++)
        {
            string suffix = attempt == 0 ? "" : "-" + attempt.ToString(CultureInfo.InvariantCulture);
            string backup = Path.Combine(directory, $"{name}-{timestamp}{suffix}{extension}");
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

    private static void DeleteTemporaryFile(string path)
    {
        try { File.Delete(path); }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // A limpeza não pode ocultar o resultado do reparo.
        }
    }
}

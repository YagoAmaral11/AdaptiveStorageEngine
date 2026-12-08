using Microsoft.Win32.SafeHandles;
using System.Buffers.Binary;

namespace AdaptiveStorageEngine;

internal sealed partial class PageStore(string path, int cachePages, bool readOnly = false) : IDisposable
{
    internal const int PageSize = 4096;
    internal const int PageTableEntrySize = sizeof(ulong) * 2;
    internal const int TombstoneEntrySize = sizeof(ulong);
    internal const int DefaultCachePages = 128;

    private readonly string filePath = Path.GetFullPath(path);
    private readonly SemaphoreSlim io = new(1, 1);
    private readonly FrequencyCache<ReadOnlyMemory<byte>> cache = new(cachePages, (int)Math.Min(1024L, 2L * cachePages));
    private SafeFileHandle? handle;

    public int CachePages => (int)cache.Capacity;

    public long Length
    {
        get
        {
            io.Wait();
            try { return RandomAccess.GetLength(GetHandle()); }
            finally { io.Release(); }
        }
    }

    public async Task CreateIfMissingAsync(CancellationToken cancellationToken)
    {
        if (File.Exists(filePath))
            return;

        using (File.OpenHandle(filePath, FileMode.CreateNew, FileAccess.Write, FileShare.ReadWrite)) { }
        AppendPages(3);
        await WriteTablesAsync(new Metadata { pageTablePageId = 1, tombstoneTablePageId = 2 }, [1], [2], cancellationToken);
    }

    public ulong AppendPages(int count)
    {
        io.Wait();
        try
        {
            SafeFileHandle file = GetHandle();
            long length = RandomAccess.GetLength(file);
            if (length % PageSize != 0)
                throw new InvalidDataException("O tamanho do arquivo não é múltiplo do tamanho da página.");
            RandomAccess.SetLength(file, checked(length + (long)count * PageSize));
            return (ulong)(length / PageSize);
        }
        finally { io.Release(); }
    }

    public async Task<ulong> CreateEmptyPageAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ulong pageId = AppendPages(1);
        await WritePageAsync(pageId, new byte[PageSize], cancellationToken);
        return pageId;
    }

    // O buffer é emprestado pelo chamador. Uma página em cache tem sua própria
    // cópia imutável e permanece legível mesmo depois de ser substituída no cache.
    public async ValueTask<ReadOnlyMemory<byte>> ReadPageAsync(ulong pageId, Memory<byte> buffer, CancellationToken cancellationToken)
    {
        await io.WaitAsync(cancellationToken);
        try
        {
            if (cache.TryGet(pageId, out ReadOnlyMemory<byte> cached))
                return cached;

            Memory<byte> destination = buffer[..PageSize];
            int read = await ReadAtAsync(GetHandle(), destination, Offset(pageId), cancellationToken);
            if (read != PageSize)
                throw new InvalidDataException($"A página {pageId} terminou durante a leitura.");
            if (!cache.CanStore(pageId, 1))
                return destination;

            ReadOnlyMemory<byte> snapshot = destination.ToArray();
            cache.Store(pageId, snapshot, 1);
            return snapshot;
        }
        finally { io.Release(); }
    }

    // Contrato da leitura pública antiga, que devolve um buffer próprio e
    // preenche bytes ausentes com zero.
    public async Task<byte[]> ReadRawPageAsync(ulong pageId, int pageSize, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pageSize);
        ulong offset = checked(pageId * (ulong)pageSize);
        if (offset > (ulong)(long.MaxValue - pageSize))
            throw new ArgumentOutOfRangeException(nameof(pageId));

        byte[] page = new byte[pageSize];
        await io.WaitAsync(cancellationToken);
        try
        {
            await ReadAtAsync(GetHandle(), page, (long)offset, cancellationToken);
            return page;
        }
        finally { io.Release(); }
    }

    public async ValueTask WritePageAsync(ulong pageId, ReadOnlyMemory<byte> page, CancellationToken cancellationToken)
    {
        await io.WaitAsync(cancellationToken);
        try
        {
            if (cache.CanStore(pageId, 1))
                cache.Store(pageId, page.ToArray(), 1);
            await RandomAccess.WriteAsync(GetHandle(), page, Offset(pageId), cancellationToken);
        }
        catch
        {
            cache.Invalidate(pageId);
            throw;
        }
        finally { io.Release(); }
    }

    public async ValueTask ClearPagePointerAsync(ulong pageId, CancellationToken cancellationToken)
    {
        await io.WaitAsync(cancellationToken);
        try
        {
            if (cache.TryPeek(pageId, out ReadOnlyMemory<byte> resident))
            {
                byte[] updated = resident.ToArray();
                updated.AsSpan(0, Page.HeaderSize).Clear();
                cache.Store(pageId, updated, 1);
            }
            await RandomAccess.WriteAsync(GetHandle(), ClearedPointer, Offset(pageId), cancellationToken);
        }
        catch
        {
            cache.Invalidate(pageId);
            throw;
        }
        finally { io.Release(); }
    }

    private static readonly byte[] ClearedPointer = new byte[Page.HeaderSize];

    public async Task<Metadata> LoadTablesAsync(CancellationToken cancellationToken)
    {
        byte[] buffer = new byte[PageSize];
        Metadata tables = DecodeMetadataHeader((await ReadPageAsync(0, buffer, cancellationToken)).Span);
        await ReadTableAsync(tables.pageTablePageId, tables.pageTableSize, PageTableEntrySize, buffer, (entries, count) =>
        {
            for (int index = 0; index < count; index++)
            {
                int offset = index * PageTableEntrySize;
                tables.pageTable.Add(BinaryPrimitives.ReadUInt64LittleEndian(entries[offset..]),
                    BinaryPrimitives.ReadUInt64LittleEndian(entries[(offset + sizeof(ulong))..]));
            }
        }, cancellationToken);
        await ReadTableAsync(tables.tombstoneTablePageId, tables.tombstoneTableSize, TombstoneEntrySize, buffer, (entries, count) =>
        {
            for (int index = 0; index < count; index++)
            {
                ulong pageId = BinaryPrimitives.ReadUInt64LittleEndian(entries[(index * TombstoneEntrySize)..]);
                if (tables.tombstoneTable.Count > 0 && pageId < tables.tombstoneTable[^1])
                    throw new InvalidDataException("A tombstoneTable não está ordenada.");
                tables.tombstoneTable.Add(pageId);
            }
        }, cancellationToken);
        return tables;
    }

    public async Task SaveTablesAsync(Metadata tables, CancellationToken cancellationToken)
    {
        byte[] buffer = new byte[PageSize];
        Metadata persisted = DecodeMetadataHeader((await ReadPageAsync(0, buffer, cancellationToken)).Span);
        List<ulong> indexPages = await ReadTableAsync(persisted.pageTablePageId, persisted.pageTableSize, PageTableEntrySize, buffer, null, cancellationToken);
        List<ulong> freePages = await ReadTableAsync(persisted.tombstoneTablePageId, persisted.tombstoneTableSize, TombstoneEntrySize, buffer, null, cancellationToken);

        int indexPageCount = GetRequiredTablePageCount(tables.pageTableSize, PageTableEntrySize);
        long freeEntryCount = (long)tables.tombstoneTableSize + Math.Max(0, indexPages.Count - indexPageCount);
        int freeCapacity = (PageSize - Page.HeaderSize) / TombstoneEntrySize;
        int freePageCount = freePages.Count;
        // Uma página liberada da lista de livres passa a ocupar uma entrada nela.
        while (freePageCount > 1 && freeEntryCount + 1 <= (long)(freePageCount - 1) * freeCapacity)
        {
            freePageCount--;
            freeEntryCount++;
        }
        freePageCount = Math.Max(freePageCount, GetRequiredTablePageCount(freeEntryCount, TombstoneEntrySize));

        ExtendTable(indexPages, indexPageCount);
        ExtendTable(freePages, freePageCount);
        ReleaseTableTail(tables, indexPages, indexPageCount);
        ReleaseTableTail(tables, freePages, freePageCount);
        await WriteTablesAsync(tables, indexPages, freePages, cancellationToken);
    }

    internal async Task WriteTablesAsync(Metadata tables, List<ulong> indexPages, List<ulong> freePages, CancellationToken cancellationToken)
    {
        byte[] page = new byte[PageSize];
        int indexCapacity = (PageSize - Page.HeaderSize) / PageTableEntrySize;
        using var pairs = tables.pageTable.GetEnumerator();
        for (int pageIndex = 0; pageIndex < indexPages.Count; pageIndex++)
        {
            Array.Clear(page);
            WriteTableLink(page, indexPages, pageIndex);
            int count = Math.Min(indexCapacity, tables.pageTable.Count - pageIndex * indexCapacity);
            for (int index = 0; index < count; index++)
            {
                pairs.MoveNext();
                var pair = pairs.Current;
                int offset = Page.HeaderSize + index * PageTableEntrySize;
                BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(offset), pair.Key);
                BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(offset + sizeof(ulong)), pair.Value);
            }
            await WritePageAsync(indexPages[pageIndex], page, cancellationToken);
        }

        int freeCapacity = (PageSize - Page.HeaderSize) / TombstoneEntrySize;
        for (int pageIndex = 0; pageIndex < freePages.Count; pageIndex++)
        {
            Array.Clear(page);
            WriteTableLink(page, freePages, pageIndex);
            int first = pageIndex * freeCapacity;
            int count = Math.Min(freeCapacity, tables.tombstoneTable.Count - first);
            for (int index = 0; index < count; index++)
                BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(Page.HeaderSize + index * TombstoneEntrySize), tables.tombstoneTable[first + index]);
            await WritePageAsync(freePages[pageIndex], page, cancellationToken);
        }

        // Altera os 24 bytes de metadados e preserva o restante da página.
        ReadOnlyMemory<byte> oldHeader = await ReadPageAsync(0, page, cancellationToken);
        if (!oldHeader.Equals((ReadOnlyMemory<byte>)page))
            oldHeader.CopyTo(page);
        BinaryPrimitives.WriteUInt64LittleEndian(page, tables.pageTablePageId);
        BinaryPrimitives.WriteUInt32LittleEndian(page.AsSpan(8), tables.pageTableSize);
        BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(12), tables.tombstoneTablePageId);
        BinaryPrimitives.WriteUInt32LittleEndian(page.AsSpan(20), tables.tombstoneTableSize);
        await WritePageAsync(0, page, cancellationToken);
    }

    private delegate void TableEntries(ReadOnlySpan<byte> entries, int count);

    private async Task<List<ulong>> ReadTableAsync(ulong first, uint count, int entrySize, byte[] buffer,
        TableEntries? visit, CancellationToken cancellationToken)
    {
        int capacity = (PageSize - Page.HeaderSize) / entrySize;
        int required = GetRequiredTablePageCount(count, entrySize);
        ulong pageCount = (ulong)(Length / PageSize);
        var ids = new List<ulong>();
        var visited = new HashSet<ulong>();
        ulong current = first;
        while (true)
        {
            if (current == 0 || current >= pageCount)
                throw new InvalidDataException($"A tabela aponta para uma página fora dos limites ({current}). Execute VERIFY.");
            if (!visited.Add(current))
                throw new InvalidDataException("A cadeia de páginas da tabela contém um ciclo inválido.");
            ids.Add(current);
            ReadOnlyMemory<byte> page = await ReadPageAsync(current, buffer, cancellationToken);
            int used = (int)Math.Min(count, (uint)capacity);
            visit?.Invoke(page.Span[Page.HeaderSize..], used);
            count -= (uint)used;
            ulong next = BinaryPrimitives.ReadUInt64LittleEndian(page.Span);
            if (next == current)
                break;
            current = next;
        }
        if (ids.Count < required)
            throw new InvalidDataException("A tabela termina antes de armazenar todos os elementos.");
        return ids;
    }

    internal static Metadata DecodeMetadataHeader(ReadOnlySpan<byte> header) => new()
    {
        pageTablePageId = BinaryPrimitives.ReadUInt64LittleEndian(header),
        pageTableSize = BinaryPrimitives.ReadUInt32LittleEndian(header[8..]),
        tombstoneTablePageId = BinaryPrimitives.ReadUInt64LittleEndian(header[12..]),
        tombstoneTableSize = BinaryPrimitives.ReadUInt32LittleEndian(header[20..])
    };

    internal static int GetRequiredTablePageCount(long count, int entrySize)
    {
        int capacity = (PageSize - Page.HeaderSize) / entrySize;
        return Math.Max(1, checked((int)((count + capacity - 1) / capacity)));
    }

    private static void WriteTableLink(byte[] page, List<ulong> pages, int index)
        => BinaryPrimitives.WriteUInt64LittleEndian(page, index + 1 < pages.Count ? pages[index + 1] : pages[index]);

    private void ExtendTable(List<ulong> pages, int required)
    {
        int count = required - pages.Count;
        if (count <= 0)
            return;
        ulong first = AppendPages(count);
        for (int index = 0; index < count; index++)
            pages.Add(first + (ulong)index);
    }

    private static void ReleaseTableTail(Metadata tables, List<ulong> pages, int required)
    {
        for (int index = required; index < pages.Count; index++)
            tables.MarkPageFree(pages[index]);
        pages.RemoveRange(required, pages.Count - required);
    }

    private static long Offset(ulong pageId) => checked((long)pageId * PageSize);

    private static async ValueTask<int> ReadAtAsync(SafeFileHandle file, Memory<byte> destination, long offset, CancellationToken cancellationToken)
    {
        int total = 0;
        while (total < destination.Length)
        {
            int count = await RandomAccess.ReadAsync(file, destination[total..], offset + total, cancellationToken);
            if (count == 0)
                break;
            total += count;
        }
        return total;
    }

    private SafeFileHandle GetHandle() => handle ??= File.OpenHandle(filePath, FileMode.Open,
        readOnly ? FileAccess.Read : FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.Asynchronous);

    public void Close()
    {
        io.Wait();
        try
        {
            cache.Clear();
            handle?.Dispose();
            handle = null;
        }
        finally { io.Release(); }
    }

    public void Dispose()
    {
        Close();
        io.Dispose();
    }
}

using System.Text;
using static AdaptiveStorageEngine.PageStore;

namespace AdaptiveStorageEngine;

internal sealed partial class InformationStore(PageStore pages, long cacheBytes)
{
    internal const long DefaultCacheBytes = 1024 * 1024;
    internal const int PayloadSize = PageSize - DataPageHeader.Size;
    private const int CacheEntryOverhead = 64;
    private static readonly byte[] ZeroPayload = new byte[PayloadSize];
    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly FrequencyCache<string> cache = new(cacheBytes, (int)Math.Min(1024, cacheBytes / CacheEntryOverhead));
    private Metadata metadata = new();
    private bool dirty;

    internal delegate void ValueChunk(ReadOnlySpan<char> text);
    internal delegate void FillPayload(Span<byte> payload);

    public bool IsAvailable { get; private set; }
    public long CacheBytes => cache.Capacity;

    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            cache.Clear();
            await pages.CreateIfMissingAsync(cancellationToken);
            metadata = await pages.LoadTablesAsync(cancellationToken);
            metadata.freePageIntervals.RebuildSorted(metadata.tombstoneTable);
            IsAvailable = true;
            dirty = false;
        }
        catch
        {
            IsAvailable = false;
            pages.Close();
            throw;
        }
        finally { gate.Release(); }
    }

    public async Task ShutdownAsync(CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            if (IsAvailable && dirty)
                await pages.SaveTablesAsync(metadata, cancellationToken);
        }
        finally
        {
            cache.Clear();
            pages.Close();
            IsAvailable = false;
            dirty = false;
            gate.Release();
        }
    }

    public async Task SaveTablesAsync(CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            await pages.SaveTablesAsync(metadata, cancellationToken);
            dirty = false;
        }
        finally { gate.Release(); }
    }

    public Task<ulong> WriteInformationAsync(ulong key, string value, bool overwrite, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(value);
        return WriteInformationAsync(key, overwrite, value, Encoding.UTF8.GetByteCount(value),
            CreateTextPayloadReader(value), cancellationToken);
    }

    internal Task<ulong> WriteInformationAsync(ulong key, long byteLength, FillPayload fill, CancellationToken cancellationToken)
        => WriteInformationAsync(key, true, null, byteLength, fill, cancellationToken);

    private async Task<ulong> WriteInformationAsync(ulong key, bool overwrite, string? value,
        long byteLength, FillPayload fill, CancellationToken cancellationToken)
    {
        int count = byteLength == 0 ? 1 : checked((int)((byteLength - 1) / PayloadSize + 1));
        await gate.WaitAsync(cancellationToken);
        try
        {
            bool exists = metadata.pageTable.TryGetValue(key, out ulong previous);
            if (exists && !overwrite)
                throw new InvalidOperationException($"A informação com ID {key} já existe.");
            if (value is null)
                cache.Invalidate(key);
            else
                UpdateCacheBeforeWrite(key, value);
            try
            {
                // Libera a cadeia anterior antes da alocação para permitir reaproveitamento imediato.
                if (exists)
                    await DeleteStoredValueAsync(key, previous, cancellationToken);
                return await WriteStoredValueAsync(key, byteLength, count, fill, cancellationToken);
            }
            catch
            {
                cache.Invalidate(key);
                throw;
            }
        }
        finally { gate.Release(); }
    }

    public async Task<bool> ReadValueAsync(ulong key, ValueChunk emit, CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            if (!metadata.pageTable.TryGetValue(key, out ulong firstPageId))
                return false;
            if (cache.TryGet(key, out string value))
            {
                emit(value.AsSpan());
                return true;
            }

            StringBuilder? capture = cache.CanStore(key, CacheEntryOverhead) ? new StringBuilder() : null;
            await ReadStoredValueAsync(firstPageId, key, chunk =>
            {
                if (capture is not null)
                {
                    if (ValueWeight((long)capture.Length + chunk.Length) <= CacheBytes)
                        capture.Append(chunk);
                    else
                        capture = null;
                }
                emit(chunk);
            }, cancellationToken);

            if (capture is not null && cache.CanStore(key, ValueWeight(capture.Length)))
                cache.Store(key, capture.ToString(), ValueWeight(capture.Length));
            return true;
        }
        finally { gate.Release(); }
    }

    public ulong GetInformationFirstPageId(ulong key)
    {
        gate.Wait();
        try
        {
            if (!metadata.pageTable.TryGetValue(key, out ulong firstPageId))
                throw new KeyNotFoundException($"A informação com ID {key} não foi encontrada.");
            return firstPageId;
        }
        finally { gate.Release(); }
    }

    public async Task<string> ReadInformationAsync(ulong firstPageId, CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            var value = new StringBuilder();
            await ReadStoredValueAsync(firstPageId, null, chunk => value.Append(chunk), cancellationToken);
            return value.ToString();
        }
        finally { gate.Release(); }
    }

    public async Task<bool> DeleteInformationAsync(ulong key, CancellationToken cancellationToken)
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            cache.Invalidate(key);
            if (!metadata.pageTable.TryGetValue(key, out ulong firstPageId))
                return false;
            await DeleteStoredValueAsync(key, firstPageId, cancellationToken);
            return true;
        }
        finally { gate.Release(); }
    }

    private static long ValueWeight(long characters) => CacheEntryOverhead + sizeof(char) * characters;

    private void UpdateCacheBeforeWrite(ulong key, string value)
    {
        int length = value.AsSpan().TrimEnd('\0').Length;
        long weight = ValueWeight(length);
        if (cache.CanStore(key, weight))
            cache.Store(key, length == value.Length ? value : value[..length], weight);
        else
            cache.Invalidate(key);
    }

    private static FillPayload CreateTextPayloadReader(string value)
    {
        const int chunkCharacters = 2048;
        byte[] encoded = new byte[Encoding.UTF8.GetMaxByteCount(chunkCharacters)];
        Encoder encoder = Encoding.UTF8.GetEncoder();
        int position = 0;
        int start = 0;
        int end = 0;
        return payload =>
        {
            while (!payload.IsEmpty)
            {
                if (start == end)
                {
                    int chars = Math.Min(chunkCharacters, value.Length - position);
                    end = encoder.GetBytes(value.AsSpan(position, chars), encoded, flush: position + chars == value.Length);
                    position += chars;
                    start = 0;
                }
                int copied = Math.Min(payload.Length, end - start);
                encoded.AsSpan(start, copied).CopyTo(payload);
                start += copied;
                payload = payload[copied..];
            }
        };
    }

    private async Task<ulong> WriteStoredValueAsync(ulong key, long remaining, int count,
        FillPayload fill, CancellationToken cancellationToken)
    {
        byte[] page = new byte[PageSize];
        List<ulong> ids = AllocatePages(count);
        dirty = true;
        int currentPage = 0;
        try
        {
            for (; currentPage < ids.Count; currentPage++)
            {
                Array.Clear(page);
                ulong next = currentPage + 1 < ids.Count ? ids[currentPage + 1] : ids[currentPage];
                new DataPageHeader(next, key, ids[0], (uint)currentPage, (uint)count).Write(page);
                int inPage = (int)Math.Min(remaining, PayloadSize);
                fill(page.AsSpan(DataPageHeader.Size, inPage));
                remaining -= inPage;
                await pages.WritePageAsync(ids[currentPage], page, cancellationToken);
            }
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or OperationCanceledException or System.Text.Json.JsonException)
        {
            // Devolve as páginas intocadas e retira a marca ativa das que a escrita alcançou.
            // Se o disco continuar indisponível, VERIFY pode identificar as páginas restantes.
            for (int index = 0; index < ids.Count; index++)
            {
                try
                {
                    if (index <= currentPage)
                        await pages.ClearPagePointerAsync(ids[index], CancellationToken.None);
                    metadata.MarkPageFree(ids[index]);
                }
                catch (Exception cleanupError) when (cleanupError is IOException or UnauthorizedAccessException) { }
            }
            throw;
        }

        metadata.pageTable.Add(key, ids[0]);
        metadata.pageTableSize++;
        return ids[0];
    }

    private List<ulong> AllocatePages(int count)
    {
        int reusable = Math.Min(count, metadata.tombstoneTable.Count);
        ulong appended = reusable < count ? pages.AppendPages(count - reusable) : 0;
        List<ulong> ids;
        if (metadata.freePageIntervals.TryTakeContiguous(count, out ids))
            metadata.tombstoneTable.RemoveRange(metadata.tombstoneTable.BinarySearch(ids[0]), count);
        else
        {
            ids = metadata.freePageIntervals.TakeAny(reusable);
            metadata.tombstoneTable.RemoveRange(0, reusable);
            for (int index = 0; index < count - reusable; index++)
                ids.Add(appended + (ulong)index);
        }
        metadata.tombstoneTableSize = (uint)metadata.tombstoneTable.Count;
        return ids;
    }

    private async Task ReadStoredValueAsync(ulong firstPageId, ulong? key, ValueChunk emit, CancellationToken cancellationToken)
    {
        byte[] pageBuffer = new byte[PageSize];
        char[] chars = new char[Encoding.UTF8.GetMaxCharCount(PageSize)];
        Decoder decoder = Encoding.UTF8.GetDecoder();
        ulong totalPages = (ulong)(pages.Length / PageSize);
        ulong current = firstPageId;
        DataPageHeader first = default;
        long trailingZeros = 0;
        for (uint index = 0; ; index++)
        {
            ReadOnlyMemory<byte> page = await ReadDataPageAsync(current, totalPages, pageBuffer, cancellationToken);
            DataPageHeader header = DataPageHeader.Read(page.Span, current);
            if (index == 0)
                first = header;
            ValidateDataPage(header, first, firstPageId, current, index, key);
            DecodePayload(page.Span[DataPageHeader.Size..], decoder, chars, ref trailingZeros, emit);
            if (header.NextPageId == current)
                break;
            current = header.NextPageId;
        }

        int finalChars = decoder.GetChars(ReadOnlySpan<byte>.Empty, chars, flush: true);
        if (finalChars > 0)
            emit(chars.AsSpan(0, finalChars));
    }

    private static void DecodePayload(ReadOnlySpan<byte> payload, Decoder decoder, char[] chars, ref long trailingZeros, ValueChunk emit)
    {
        int used = payload.Length;
        while (used > 0 && payload[used - 1] == 0)
            used--;
        if (used == 0)
        {
            trailingZeros += payload.Length;
            return;
        }

        // Zeros entre caracteres fazem parte do valor. Somente o sufixo é preenchimento.
        while (trailingZeros > 0)
        {
            int count = (int)Math.Min(trailingZeros, ZeroPayload.Length);
            int written = decoder.GetChars(ZeroPayload.AsSpan(0, count), chars, flush: false);
            emit(chars.AsSpan(0, written));
            trailingZeros -= count;
        }
        int decoded = decoder.GetChars(payload[..used], chars, flush: false);
        if (decoded > 0)
            emit(chars.AsSpan(0, decoded));
        trailingZeros = payload.Length - used;
    }

    private async Task DeleteStoredValueAsync(ulong key, ulong firstPageId, CancellationToken cancellationToken)
    {
        byte[] buffer = new byte[PageSize];
        ulong totalPages = (ulong)(pages.Length / PageSize);
        var chain = new List<ulong>();
        ulong current = firstPageId;
        DataPageHeader first = default;
        for (uint index = 0; ; index++)
        {
            ReadOnlyMemory<byte> page = await ReadDataPageAsync(current, totalPages, buffer, cancellationToken);
            DataPageHeader header = DataPageHeader.Read(page.Span, current);
            if (index == 0)
                first = header;
            ValidateDataPage(header, first, firstPageId, current, index, key);
            chain.Add(current);
            if (header.NextPageId == current)
                break;
            current = header.NextPageId;
        }

        // A raiz deixa de ser recuperável antes de devolver as páginas à lista de livres.
        await pages.ClearPagePointerAsync(firstPageId, cancellationToken);
        metadata.pageTable.Remove(key);
        metadata.pageTableSize--;
        metadata.MarkPageFree(firstPageId);
        dirty = true;
        for (int index = 1; index < chain.Count; index++)
        {
            await pages.ClearPagePointerAsync(chain[index], cancellationToken);
            metadata.MarkPageFree(chain[index]);
        }
    }

    private ValueTask<ReadOnlyMemory<byte>> ReadDataPageAsync(ulong pageId, ulong totalPages, byte[] buffer, CancellationToken cancellationToken)
    {
        if (pageId == 0 || pageId >= totalPages)
            throw new InvalidDataException($"A cadeia aponta para uma página fora dos limites ({pageId}). Execute VERIFY.");
        return pages.ReadPageAsync(pageId, buffer, cancellationToken);
    }

    private static void ValidateDataPage(DataPageHeader header, DataPageHeader first, ulong firstPageId, ulong pageId, uint index, ulong? key)
    {
        if (!header.BelongsTo(first, firstPageId, index))
            throw new InvalidDataException($"Cabeçalho incompatível com a cadeia na página {pageId}. Execute VERIFY.");
        if ((header.NextPageId == pageId) != (index == header.PageCount - 1))
            throw new InvalidDataException($"Comprimento da cadeia incorreto na página {pageId}. Execute VERIFY.");
        if (key.HasValue && header.Key != key.Value)
            throw new InvalidDataException($"A página {pageId} pertence a outra chave. Execute VERIFY.");
    }
}

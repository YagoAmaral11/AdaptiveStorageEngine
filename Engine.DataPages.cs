using System.Buffers.Binary;

namespace AdaptiveStorageEngine;

public static partial class Engine
{
    private readonly record struct DataPageHeader(ulong NextPageId, ulong Key, ulong FirstPageId, uint Index, uint PageCount)
    {
        // IDs físicos usam no máximo 51 bits. O byte alto identifica páginas de valor.
        private const ulong FormatTag = 0xA500000000000000UL;
        private const ulong PageIdMask = 0x00FFFFFFFFFFFFFFUL;
        public const int Size = 32;

        public static bool TryRead(ReadOnlySpan<byte> page, out DataPageHeader header)
        {
            ulong pointer = BinaryPrimitives.ReadUInt64LittleEndian(page);
            if ((pointer & ~PageIdMask) != FormatTag)
            {
                header = default;
                return false;
            }

            header = new DataPageHeader(
                pointer & PageIdMask,
                BinaryPrimitives.ReadUInt64LittleEndian(page[8..]),
                BinaryPrimitives.ReadUInt64LittleEndian(page[16..]),
                BinaryPrimitives.ReadUInt32LittleEndian(page[24..]),
                BinaryPrimitives.ReadUInt32LittleEndian(page[28..]));
            return true;
        }

        public static DataPageHeader Read(ReadOnlySpan<byte> page, ulong pageId)
        {
            if (!TryRead(page, out DataPageHeader header))
                throw new InvalidDataException($"A página {pageId} não tem um cabeçalho de valor válido. Execute VERIFY.");
            return header;
        }

        public void Write(Span<byte> page)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(page, FormatTag | NextPageId);
            BinaryPrimitives.WriteUInt64LittleEndian(page[8..], Key);
            BinaryPrimitives.WriteUInt64LittleEndian(page[16..], FirstPageId);
            BinaryPrimitives.WriteUInt32LittleEndian(page[24..], Index);
            BinaryPrimitives.WriteUInt32LittleEndian(page[28..], PageCount);
        }

        public bool BelongsTo(DataPageHeader first, ulong firstPageId, uint index)
            => FirstPageId == firstPageId && Key == first.Key &&
                PageCount == first.PageCount && Index == index && index < PageCount;
    }

    private static async Task<byte[]> ReadExistingDataPageAsync(ulong pageId, CancellationToken cancellationToken)
    {
        ulong pageCount = (ulong)(RandomAccess.GetLength(GetPageFileHandle()) / PageSize);
        if (pageId == 0 || pageId >= pageCount)
            throw new InvalidDataException($"A cadeia aponta para uma página fora dos limites ({pageId}). Execute VERIFY.");
        return await ReadPageAsync(pageId, PageSize, cancellationToken);
    }

    private static void ValidateDataPage(DataPageHeader header, DataPageHeader first, ulong firstPageId, ulong pageId, uint index)
    {
        if (!header.BelongsTo(first, firstPageId, index))
            throw new InvalidDataException($"Cabeçalho incompatível com a cadeia na página {pageId}. Execute VERIFY.");
        if ((header.NextPageId == pageId) != (index == header.PageCount - 1))
            throw new InvalidDataException($"Comprimento da cadeia incorreto na página {pageId}. Execute VERIFY.");
    }
}

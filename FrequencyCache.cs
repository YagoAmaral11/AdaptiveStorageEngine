namespace AdaptiveStorageEngine;

// LFU com desempate pela recência. O histórico de misses é limitado para que
// uma sequência de chaves novas não faça o próprio cache crescer sem limite.
internal sealed class FrequencyCache<T>(long capacity, int missLimit = 1024)
{
    private readonly Dictionary<ulong, Entry> entries = [];
    private readonly SortedSet<Entry> evictionOrder = new(Comparer<Entry>.Create((left, right) =>
    {
        int frequency = left.Frequency.CompareTo(right.Frequency);
        return frequency != 0 ? frequency : left.LastUse.CompareTo(right.LastUse);
    }));
    private readonly Dictionary<ulong, Miss> misses = [];
    private readonly LinkedList<ulong> missOrder = [];
    private long used;
    private long clock;

    public long Capacity { get; } = capacity;

    public bool TryGet(ulong key, out T value)
    {
        if (entries.TryGetValue(key, out Entry? entry))
        {
            evictionOrder.Remove(entry);
            if (entry.Frequency < int.MaxValue)
                entry.Frequency++;
            entry.LastUse = ++clock;
            evictionOrder.Add(entry);
            value = entry.Value;
            return true;
        }

        if (Capacity > 0 && missLimit > 0)
            RecordMiss(key);
        value = default!;
        return false;
    }

    public bool TryPeek(ulong key, out T value)
    {
        if (entries.TryGetValue(key, out Entry? entry))
        {
            value = entry.Value;
            return true;
        }
        value = default!;
        return false;
    }

    public bool CanStore(ulong key, long weight)
    {
        if (weight <= 0 || weight > Capacity)
            return false;

        entries.TryGetValue(key, out Entry? current);
        long remaining = Capacity - used + (current?.Weight ?? 0);
        if (remaining >= weight)
            return true;

        int frequency = current?.Frequency ?? MissFrequency(key);
        foreach (Entry victim in evictionOrder)
        {
            if (ReferenceEquals(current, victim))
                continue;
            if (victim.Frequency > frequency)
                return false;
            remaining += victim.Weight;
            if (remaining >= weight)
                return true;
        }
        return false;
    }

    // Requer CanStore para o mesmo peso, sem outra mutação entre os dois.
    public void Store(ulong key, T value, long weight)
    {
        int frequency = entries.TryGetValue(key, out Entry? current) ? current.Frequency : MissFrequency(key);
        RemoveEntry(key);
        while (Capacity - used < weight)
            RemoveEntry(evictionOrder.Min!.Key);
        if (misses.Remove(key, out Miss? previous))
            missOrder.Remove(previous.Node);

        var entry = new Entry(key, value, weight, frequency, ++clock);
        entries.Add(key, entry);
        evictionOrder.Add(entry);
        used += weight;
    }

    public void Invalidate(ulong key)
    {
        RemoveEntry(key);
        if (misses.Remove(key, out Miss? miss))
            missOrder.Remove(miss.Node);
    }

    public void Clear()
    {
        entries.Clear();
        evictionOrder.Clear();
        misses.Clear();
        missOrder.Clear();
        used = 0;
        clock = 0;
    }

    private int MissFrequency(ulong key) => misses.TryGetValue(key, out Miss? miss) ? miss.Frequency : 1;

    private void RemoveEntry(ulong key)
    {
        if (entries.Remove(key, out Entry? entry))
        {
            evictionOrder.Remove(entry);
            used -= entry.Weight;
        }
    }

    private void RecordMiss(ulong key)
    {
        if (misses.TryGetValue(key, out Miss? current))
        {
            if (current.Frequency < int.MaxValue)
                current.Frequency++;
            missOrder.Remove(current.Node);
            missOrder.AddLast(current.Node);
            return;
        }

        if (misses.Count == missLimit)
        {
            misses.Remove(missOrder.First!.Value);
            missOrder.RemoveFirst();
        }
        misses.Add(key, new Miss(missOrder.AddLast(key)));
    }

    private sealed class Entry(ulong key, T value, long weight, int frequency, long lastUse)
    {
        public ulong Key { get; } = key;
        public T Value { get; } = value;
        public long Weight { get; } = weight;
        public int Frequency { get; set; } = frequency;
        public long LastUse { get; set; } = lastUse;
    }

    private sealed class Miss(LinkedListNode<ulong> node)
    {
        public LinkedListNode<ulong> Node { get; } = node;
        public int Frequency { get; set; } = 1;
    }
}

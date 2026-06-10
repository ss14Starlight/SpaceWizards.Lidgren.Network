using System.Collections.Generic;

namespace Lidgren.Network;

public partial class NetPeer
{
	// Starlight start
	private sealed class ReceivedFragmentGroup
	{
		public double LastReceived;
		public readonly int TotalBytes;
		public readonly int ChunkByteSize;
		public readonly int TotalNumChunks;
		public readonly Dictionary<int, byte[]> Chunks;
		public long ReceivedBytes;
		public double CreatedAt;

		public ReceivedFragmentGroup(int totalBytes, int chunkByteSize, int totalNumChunks)
		{
			TotalBytes = totalBytes;
			ChunkByteSize = chunkByteSize;
			TotalNumChunks = totalNumChunks;
			Chunks = new Dictionary<int, byte[]>();
		}
	}
	// Starlight end
}

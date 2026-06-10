using System;
using System.Threading;
using System.Collections.Generic;

namespace Lidgren.Network
{
	public partial class NetPeer
	{
		private int m_lastUsedFragmentGroup;

		// Starlight start 
		private long m_fragmentReassemblyBytes;
		private double m_lastFragmentGroupSweep;
		// Starlight end

		private readonly Dictionary<NetConnection, Dictionary<int, ReceivedFragmentGroup>> m_receivedFragmentGroups;

		// on user thread
		private NetSendResult SendFragmentedMessage(NetOutgoingMessage msg, IList<NetConnection> recipients, NetDeliveryMethod method, int sequenceChannel)
		{
			// Note: this group id is PER SENDING/NetPeer; ie. same id is sent to all recipients;
			// this should be ok however; as long as recipients differentiate between same id but different sender
			int group = Interlocked.Increment(ref m_lastUsedFragmentGroup);
			if (group >= NetConstants.MaxFragmentationGroups)
			{
				// @TODO: not thread safe; but in practice probably not an issue
				m_lastUsedFragmentGroup = 1;
				group = 1;
			}
			msg.m_fragmentGroup = group;

			// do not send msg; but set fragmentgroup in case user tries to recycle it immediately

			// create fragmentation specifics
			int totalBytes = msg.LengthBytes;

			// determine minimum mtu for all recipients
			int mtu = GetMTU(recipients);
			int bytesPerChunk = NetFragmentationHelper.GetBestChunkSize(group, totalBytes, mtu);

			int numChunks = totalBytes / bytesPerChunk;
			if (numChunks * bytesPerChunk < totalBytes)
				numChunks++;

			NetSendResult retval = NetSendResult.Sent;

			int bitsPerChunk = bytesPerChunk * 8;
			int bitsLeft = msg.LengthBits;
			for (int i = 0; i < numChunks; i++)
			{
				NetOutgoingMessage chunk = CreateMessage(0);

				chunk.m_bitLength = (bitsLeft > bitsPerChunk ? bitsPerChunk : bitsLeft);
				chunk.m_data = msg.m_data;
				chunk.m_fragmentGroup = group;
				chunk.m_fragmentGroupTotalBits = totalBytes * 8;
				chunk.m_fragmentChunkByteSize = bytesPerChunk;
				chunk.m_fragmentChunkNumber = i;

				NetException.Assert(chunk.m_bitLength != 0);
				NetException.Assert(chunk.GetEncodedSize() < mtu);

				Interlocked.Add(ref chunk.m_recyclingCount, recipients.Count);

				foreach (NetConnection recipient in recipients)
				{
					var res = recipient.EnqueueMessage(chunk, method, sequenceChannel);
					if (res == NetSendResult.Dropped)
						Interlocked.Decrement(ref chunk.m_recyclingCount);
					if ((int)res > (int)retval)
						retval = res; // return "worst" result
				}

				bitsLeft -= bitsPerChunk;
			}

			return retval;
		}

		private void HandleReleasedFragment(NetIncomingMessage im)
		{
			VerifyNetworkThread();

			//
			// read fragmentation header and combine fragments
			//
			int ptr = NetFragmentationHelper.ReadHeader(
				im.Data, 0,
				out int group,
				out int totalBits,
				out int chunkByteSize,
				out int chunkNumber
			);

			// Starlight start 
			int payloadLength = im.LengthBytes - ptr;
			int totalBytes = NetUtility.BytesToHoldBits(totalBits);

			if (im.SenderConnection == null
				|| group <= 0
				|| totalBits <= 0
				|| chunkByteSize <= 0
				|| chunkByteSize > NetConstants.MaximumFragmentChunkSize
				|| totalBytes <= 0
				|| totalBytes > NetConstants.MaximumFragmentGroupSize
				|| payloadLength <= 0
				|| payloadLength > chunkByteSize)
			{
				LogWarning($"Dropping malformed fragment from {im.SenderEndPoint} (group={group}, totalBits={totalBits}, chunkByteSize={chunkByteSize}, payload={payloadLength})");
				Recycle(im);
				return;
			}

			int totalNumChunks = (totalBytes + chunkByteSize - 1) / chunkByteSize;

			if (totalNumChunks > NetConstants.MaximumFragmentTotalChunks
				|| chunkNumber < 0
				|| chunkNumber >= totalNumChunks
				|| (long)chunkNumber * chunkByteSize + payloadLength > totalBytes)
			{
				LogWarning($"Dropping out-of-range fragment {chunkNumber}/{totalNumChunks} from {im.SenderEndPoint}");
				Recycle(im);
				return;
			}

			NetConnection sender = im.SenderConnection!;

			if (!m_receivedFragmentGroups.TryGetValue(sender, out Dictionary<int, ReceivedFragmentGroup>? groups))
			{
				groups = new Dictionary<int, ReceivedFragmentGroup>();
				m_receivedFragmentGroups[sender] = groups;
			}

			bool isNewGroup = !groups.TryGetValue(group, out ReceivedFragmentGroup? info);

			// A later fragment must agree with the size/chunking the group was created with.
			if (!isNewGroup && (info!.TotalBytes != totalBytes || info.ChunkByteSize != chunkByteSize))
			{
				LogWarning($"Dropping inconsistent fragment for group {group} from {im.SenderEndPoint}");
				Recycle(im);
				return;
			}

			// Bound concurrent groups per connection.
			if (isNewGroup && groups.Count >= NetConstants.MaximumConcurrentFragmentGroups)
			{
				LogWarning($"Too many concurrent fragment groups from {im.SenderEndPoint}; dropping fragment");
				Recycle(im);
				return;
			}

			if (!isNewGroup && info!.Chunks.ContainsKey(chunkNumber))
			{
				Recycle(im);
				return;
			}

			long chunkCharge = payloadLength + NetConstants.FragmentChunkOverheadBytes;
			long connectionBytes = 0;
			foreach (ReceivedFragmentGroup g in groups.Values)
				connectionBytes += g.ReceivedBytes;

			if (connectionBytes + chunkCharge > NetConstants.MaximumFragmentReassemblyBytesPerConnection
				|| m_fragmentReassemblyBytes + chunkCharge > NetConstants.MaximumFragmentReassemblyBytes)
			{
				LogWarning($"Fragment reassembly budget exceeded; dropping fragment from {im.SenderEndPoint}");
				Recycle(im);
				return;
			}

			if (isNewGroup)
			{
				info = new ReceivedFragmentGroup(totalBytes, chunkByteSize, totalNumChunks);
				info.CreatedAt = NetTime.Now;
				groups[group] = info;
			}

			// store this chunk's payload (copied out of the incoming message, which is recycled below)
			byte[] payload = new byte[payloadLength];
			Buffer.BlockCopy(im.Data, ptr, payload, 0, payloadLength);
			info!.Chunks[chunkNumber] = payload;
			info.ReceivedBytes += chunkCharge;
			info.LastReceived = NetTime.Now;
			m_fragmentReassemblyBytes += chunkCharge;

			LogVerbose($"Received fragment {chunkNumber} of {totalNumChunks} ({info.Chunks.Count} chunks received)");

			if (info.Chunks.Count == totalNumChunks)
			{
				byte[] data = new byte[totalBytes];
				foreach (KeyValuePair<int, byte[]> kv in info.Chunks)
					Buffer.BlockCopy(kv.Value, 0, data, kv.Key * chunkByteSize, kv.Value.Length);

				groups.Remove(group);
				m_fragmentReassemblyBytes -= info.ReceivedBytes;
				if (m_fragmentReassemblyBytes < 0)
					m_fragmentReassemblyBytes = 0;

				im.m_data = data;
				im.m_bitLength = totalBits;
				im.m_isFragment = false;

				LogVerbose($"Fragment group #{group} fully received in {totalNumChunks} chunks ({totalBits} bits)");
				ReleaseMessage(im);
			}
			else
			{
				// payload has been copied out; recycle this incoming message
				Recycle(im);
			}
			// Starlight end
		}

		// Starlight start 
		private void SweepExpiredFragmentGroups(double now)
		{
			VerifyNetworkThread();

			if (now - m_lastFragmentGroupSweep < NetConstants.FragmentGroupSweepIntervalSeconds && now >= m_lastFragmentGroupSweep)
				return;
			m_lastFragmentGroupSweep = now;

			if (m_receivedFragmentGroups.Count == 0)
			{
				m_fragmentReassemblyBytes = 0;
				return;
			}

			long liveBytes = 0;
			List<NetConnection>? emptyConnections = null;

			foreach (var connectionGroups in m_receivedFragmentGroups)
			{
				Dictionary<int, ReceivedFragmentGroup> groups = connectionGroups.Value;
				List<int>? expired = null;

				foreach (var groupEntry in groups)
				{
					// Evict on idle (no new chunk for a while) OR on total lifetime (kept alive by keepalives but
					// never completing — the pool-pinning case).
					if (now - groupEntry.Value.LastReceived > NetConstants.FragmentGroupTimeoutSeconds
						|| now - groupEntry.Value.CreatedAt > NetConstants.FragmentGroupMaxLifetimeSeconds)
						(expired ??= new List<int>()).Add(groupEntry.Key);
					else
						liveBytes += groupEntry.Value.ReceivedBytes;
				}

				if (expired != null)
				{
					foreach (int groupId in expired)
						groups.Remove(groupId);
					LogVerbose($"Evicted {expired.Count} stale fragment group(s)");
				}

				if (groups.Count == 0)
					(emptyConnections ??= new List<NetConnection>()).Add(connectionGroups.Key);
			}

			if (emptyConnections != null)
			{
				foreach (NetConnection connection in emptyConnections)
					m_receivedFragmentGroups.Remove(connection);
			}

			m_fragmentReassemblyBytes = liveBytes;
		}

		private void DropFragmentGroupsForConnection(NetConnection connection)
		{
			VerifyNetworkThread();

			if (m_receivedFragmentGroups.Remove(connection, out Dictionary<int, ReceivedFragmentGroup>? groups))
			{
				foreach (ReceivedFragmentGroup g in groups.Values)
					m_fragmentReassemblyBytes -= g.ReceivedBytes;
				if (m_fragmentReassemblyBytes < 0)
					m_fragmentReassemblyBytes = 0;
			}
		}
		// Starlight end
	}
}

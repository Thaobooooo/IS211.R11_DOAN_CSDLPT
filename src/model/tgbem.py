"""Temporal Graph-Based Embedding Model (TGBEM: GNN + TCN) in pure PyTorch."""

from __future__ import annotations

import time
from collections import deque
from pathlib import Path
from typing import Sequence

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F

from src.common.schema import ETLEvent
from src.model.graph_builder import FEATURE_DIM, extract_window_graph


class GraphConvLayer(nn.Module):
    """GraphSAGE-style residual Graph Convolution: H' = sigma(X W_self + A_hat X W_neigh)."""

    def __init__(self, in_dim: int, out_dim: int, dropout: float = 0.2) -> None:
        super().__init__()
        self.self_linear = nn.Linear(in_dim, out_dim)
        self.neigh_linear = nn.Linear(in_dim, out_dim)
        self.norm = nn.LayerNorm(out_dim)
        self.dropout = nn.Dropout(dropout)

    def forward(self, x: torch.Tensor, adj_norm: torch.Tensor) -> torch.Tensor:
        agg = torch.matmul(adj_norm, x)
        out = self.self_linear(x) + self.neigh_linear(agg)
        out = self.norm(out)
        out = F.relu(out)
        return self.dropout(out)


class CausalConvBlock(nn.Module):
    """Dilated causal 1D convolution block with residual connection."""

    def __init__(self, channels: int, kernel_size: int = 3, dilation: int = 1, dropout: float = 0.2) -> None:
        super().__init__()
        self.pad = (kernel_size - 1) * dilation
        self.conv = nn.Conv1d(channels, channels, kernel_size=kernel_size, dilation=dilation)
        self.dropout = nn.Dropout(dropout)

    def forward(self, seq: torch.Tensor) -> torch.Tensor:
        # seq shape: (1, C, T)
        padded = F.pad(seq, (self.pad, 0))
        out = F.relu(self.conv(padded))
        out = self.dropout(out)
        return seq + out


class TemporalConvNet(nn.Module):
    """2-layer Dilated Causal TCN over window-level graph embeddings."""

    def __init__(self, channels: int, kernel_size: int = 3, dropout: float = 0.2) -> None:
        super().__init__()
        self.block1 = CausalConvBlock(channels, kernel_size=kernel_size, dilation=1, dropout=dropout)
        self.block2 = CausalConvBlock(channels, kernel_size=kernel_size, dilation=2, dropout=dropout)

    def forward(self, seq: torch.Tensor) -> torch.Tensor:
        # seq shape: (T, C) -> returns last step context (C,)
        x = seq.transpose(0, 1).unsqueeze(0)  # (1, C, T)
        x = self.block1(x)
        x = self.block2(x)
        return x[0, :, -1]


class TGBEMModel(nn.Module):
    """TGBEM combining spatial GNN embeddings with temporal TCN context."""

    def __init__(
        self,
        in_dim: int = FEATURE_DIM,
        hidden_dim: int = 64,
        tcn_window: int = 8,
        dropout: float = 0.2,
        use_gnn: bool = True,
        use_tcn: bool = True,
    ) -> None:
        super().__init__()
        self.in_dim = in_dim
        self.hidden_dim = hidden_dim
        self.tcn_window = tcn_window
        self.use_gnn = use_gnn
        self.use_tcn = use_tcn

        self.gnn1 = GraphConvLayer(in_dim, hidden_dim, dropout=dropout)
        self.gnn2 = GraphConvLayer(hidden_dim, hidden_dim, dropout=dropout)
        self.tcn = TemporalConvNet(hidden_dim, kernel_size=3, dropout=dropout)

        self.classifier = nn.Sequential(
            nn.Linear(hidden_dim * 2, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, 1),
        )

    def encode_window(self, x: torch.Tensor, adj_norm: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        """Compute node embeddings H_t and pooled graph summary g_t."""
        adj_used = (
            adj_norm
            if self.use_gnn
            else torch.zeros_like(adj_norm)
        )
        h = self.gnn1(x, adj_used)
        h = self.gnn2(h, adj_used)
        g_t = h.mean(dim=0)
        return h, g_t

    def forward_window(
        self,
        x: torch.Tensor,
        adj_norm: torch.Tensor,
        history_embeddings: Sequence[torch.Tensor] | None = None,
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Predict per-node anomaly logits for the current window given past graph embeddings."""
        node_emb, g_t = self.encode_window(x, adj_norm)
        if self.use_tcn:
            if history_embeddings:
                seq = torch.stack(list(history_embeddings) + [g_t], dim=0)
            else:
                seq = g_t.unsqueeze(0)
            seq = seq[-self.tcn_window :]
            temporal_ctx = self.tcn(seq)
        else:
            temporal_ctx = torch.zeros_like(g_t)
        ctx_expanded = temporal_ctx.unsqueeze(0).expand(node_emb.size(0), -1)
        fused = torch.cat([node_emb, ctx_expanded], dim=-1)
        logits = self.classifier(fused).squeeze(-1)
        return logits, g_t


class TGBEMOnlineDetector:
    """Stateful online inference wrapper maintaining a sliding history of graph embeddings."""

    def __init__(
        self,
        weights_path: str | Path,
        device: str = "cpu",
        threshold_override: float | None = None,
    ) -> None:
        self.device = torch.device(device)
        checkpoint = torch.load(Path(weights_path), map_location=self.device, weights_only=False)
        cfg = checkpoint["config"]
        self.model = TGBEMModel(
            in_dim=cfg["in_dim"],
            hidden_dim=cfg["hidden_dim"],
            tcn_window=cfg["tcn_window"],
            dropout=cfg.get("dropout", 0.2),
            use_gnn=cfg.get("use_gnn", True),
            use_tcn=cfg.get("use_tcn", True),
        ).to(self.device)
        self.model.load_state_dict(checkpoint["state_dict"])
        self.model.eval()

        self.threshold: float = (
            float(threshold_override)
            if threshold_override is not None
            else float(checkpoint.get("threshold", 0.5))
        )
        self.history: deque[torch.Tensor] = deque(maxlen=max(1, cfg["tcn_window"] - 1))

    @torch.no_grad()
    def score_window(self, events: Sequence[ETLEvent]) -> tuple[np.ndarray, float]:
        """Run online TGBEM inference on a window and return (scores, inference_ms)."""
        if not events:
            return np.zeros((0,), dtype=np.float32), 0.0

        t0 = time.perf_counter()
        x_np, adj_np, _, _ = extract_window_graph(events)
        x = torch.from_numpy(x_np).to(self.device)
        adj = torch.from_numpy(adj_np).to(self.device)

        logits, g_t = self.model.forward_window(x, adj, list(self.history))
        scores = torch.sigmoid(logits).cpu().numpy().astype(np.float32)
        self.history.append(g_t.detach())

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return scores, elapsed_ms

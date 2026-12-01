"""Strict model artifact loading following output paths in the training scripts."""
from pathlib import Path
import json, glob, hashlib
import joblib
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import torch.nn.functional as F
from runtime.contracts import L1_FEATURES

class Layer1LSTM(nn.Module):
    def __init__(self,input_size,hidden_size=64,num_layers=2,dropout=.2):
        super().__init__()
        self.lstm=nn.LSTM(input_size,hidden_size,num_layers,batch_first=True,dropout=dropout if num_layers>1 else 0.0)
        self.dropout=nn.Dropout(dropout)
        self.classifier=nn.Linear(hidden_size,1)
    def forward(self,x):
        out,_=self.lstm(x)
        return self.classifier(self.dropout(out[:,-1,:])).squeeze(1)

class MeanSAGEConv(nn.Module):
    def __init__(self,inc,outc):
        super().__init__(); self.self_linear=nn.Linear(inc,outc); self.neighbor_linear=nn.Linear(inc,outc)
    def forward(self,x,edge_index):
        src,tgt=edge_index; b,n,_=x.shape
        sums=torch.zeros_like(x); sums.index_add_(1,tgt,x[:,src,:])
        deg=torch.zeros(n,dtype=x.dtype,device=x.device); deg.index_add_(0,tgt,torch.ones(tgt.shape[0],dtype=x.dtype,device=x.device))
        return self.self_linear(x)+self.neighbor_linear(sums/deg.clamp(min=1).view(1,n,1))
class GraphSAGE(nn.Module):
    def __init__(self,input_dim,hidden_dim,dropout):
        super().__init__(); self.conv1=MeanSAGEConv(input_dim,hidden_dim); self.conv2=MeanSAGEConv(hidden_dim,hidden_dim); self.dropout=nn.Dropout(dropout); self.node_head=nn.Sequential(nn.Linear(hidden_dim,32),nn.ReLU(),nn.Dropout(dropout),nn.Linear(32,1))
    def forward(self,x,edge_index):
        x=self.dropout(F.relu(self.conv1(x,edge_index))); x=self.dropout(F.relu(self.conv2(x,edge_index))); return self.node_head(x).squeeze(-1)

class ModelStore:
    def __init__(self,root:Path):
        self.root=root; self.l1hgb=None; self.l1lstm=None; self.l1scaler=None; self.l2rf=None; self.l2sage=None; self.l2scaler=None; self.l3hgb=None; self.tinybert=None; self.tok=None; self.l3threshold=.5; self.l3max_length=256; self.l3overlap=32; self.device=torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    def require(self,path,description):
        if not path.exists(): raise FileNotFoundError(f"{description} missing at expected training-script output path: {path}. Run the corresponding training script first.")
        return path
    def load(self):
        # Layer 1 output paths declared by train_layer1_sentry.py / train_layer1_lstm.py
        p=self.root/'layer1_infrastructure/models/layer1_hgb.joblib'; self.require(p,'Layer1 Model1 HGB'); self.l1hgb=joblib.load(p)
        if list(self.l1hgb.get('features',[]))!=L1_FEATURES: raise RuntimeError('Layer1 HGB feature order/count does not match the training feature builder (39 features). Retrain from the supplied source.')
        p=self.root/'layer1_infrastructure/models/layer1_lstm.pt'; self.require(p,'Layer1 Model2 LSTM'); ck=torch.load(p,map_location='cpu',weights_only=False)
        self.l1scaler=joblib.load(self.require(self.root/'layer1_infrastructure/models/layer1_lstm_scaler.joblib','Layer1 LSTM scaler'))
        self.l1lstm=Layer1LSTM(int(ck['input_size']),int(ck['hidden_size']),int(ck['num_layers']),float(ck['dropout'])); self.l1lstm.load_state_dict(ck['state_dict']); self.l1lstm.eval(); self.l1threshold=float(ck['threshold']); self.l1seq=int(ck.get('sequence_length',30)); self.l1features=list(ck.get('features',[]));
        if self.l1features!=L1_FEATURES: raise RuntimeError('Layer1 LSTM checkpoint feature contract mismatch; retrain from the supplied training script.')
        # Layer 2 outputs declared by train_layer2_random_forest.py / train_layer2_graphsage.py
        p=self.root/'layer2_infrastructure/data/processed/layer2_service_rf_tuned.joblib'; self.require(p,'Layer2 Model1 RF'); self.l2rf=joblib.load(p)
        p=self.root/'layer2_infrastructure/data/processed/layer2_service_graphsage_tuned.pt'; self.require(p,'Layer2 Model2 GraphSAGE'); ck2=torch.load(p,map_location='cpu',weights_only=False)
        psc=self.root/'layer2_infrastructure/data/processed/layer2_service_graphsage_tuned_scaler.joblib'; self.require(psc,'Layer2 GraphSAGE scaler'); self.l2scaler=joblib.load(psc)
        manifest=json.loads((self.root/'layer2_infrastructure/data/processed/feature_manifest.json').read_text(encoding='utf-8'))
        if self.l2rf.get('schema')!=manifest.get('schema_version') or list(self.l2rf.get('feature_order',[]))!=list(manifest.get('feature_order',[])): raise RuntimeError('Layer2 RF feature manifest/schema mismatch; rebuild and retrain from source.')
        if ck2.get('schema')!=manifest.get('schema_version') or list(ck2.get('feature_order',[]))!=list(manifest.get('feature_order',[])) or list(ck2.get('services',[]))!=list(manifest.get('services',[])) or list(ck2.get('edges',[]))!=list(manifest.get('edges',[])): raise RuntimeError('Layer2 GraphSAGE checkpoint is incompatible with the supplied training feature manifest/topology.')
        if list(self.l2scaler.get('feature_order',[]))!=list(manifest.get('feature_order',[])): raise RuntimeError('Layer2 scaler feature order mismatch.')
        self.l2sage=GraphSAGE(int(ck2['input_dim']),int(ck2['hidden_dim']),float(ck2['dropout'])); self.l2sage.load_state_dict(ck2['model_state_dict']); self.l2sage.eval(); self.l2threshold=float(ck2['threshold']); self.l2checkpoint=ck2; self.l2feature_order=list(ck2['feature_order']); self.l2services=list(ck2['services']); self.l2edges=list(ck2['edges'])
        # Layer 3 HGB pipeline + TinyBERT outputs are under model_results/<experiment>/.
        results=self.root/'layer3_infrastructure/layer3_data/processed/model_results'
        hgb_by_exp={p.parent.name:p for p in results.glob('*/layer3_hgb_session_pipeline.joblib')}
        tiny_by_exp={p.parent.parent.name:p for p in results.glob('*/tinybert_session_model/model')}
        if not hgb_by_exp: raise FileNotFoundError('Layer3 HGB Model1 not found under training-script model_results output. Train train_layer3.py.')
        if not tiny_by_exp: raise FileNotFoundError('Layer3 TinyBERT Model2 not found under training-script model_results output. Train train_layer3_2.py.')
        common=sorted(set(hgb_by_exp)&set(tiny_by_exp))
        if not common: raise RuntimeError('No Layer3 HGB/TinyBERT experiment folder contains both trained models. Train both from the same session dataset; refusing to mix experiments.')
        exp=max(common,key=lambda name:(results/name).stat().st_mtime)
        hgb_path=hgb_by_exp[exp]; tiny_path=tiny_by_exp[exp]; tiny_dir=tiny_path.parent
        from transformers import AutoTokenizer, AutoModelForSequenceClassification
        self.l3hgb=joblib.load(hgb_path); self.tinybert=AutoModelForSequenceClassification.from_pretrained(str(tiny_path),local_files_only=True).to(self.device); self.tok=AutoTokenizer.from_pretrained(str(tiny_path),local_files_only=True); self.tinybert.eval()
        metrics=tiny_dir/'tinybert_session_metrics.json'
        if metrics.exists():
            m=json.loads(metrics.read_text(encoding='utf-8')); self.l3threshold=float(m.get('calibrated_threshold',m.get('threshold',.5))); self.l3max_length=int(m.get('max_length',256)); self.l3overlap=int(m.get('chunk_overlap',32))
        return self
    def predict_l1_hgb(self,feature_dict):
        b=self.l1hgb; model=b['model']; names=b.get('features',[]); X=pd.DataFrame([[feature_dict[n] for n in names]],columns=names); p=float(model.predict_proba(X)[0,1]); return p,p>=float(b['threshold'])
    def predict_l1_lstm(self,seq):
        x=np.asarray(seq,dtype=float)
        # training uses StandardScaler transform on continuous 39 feature matrix
        if x.ndim != 2 or x.shape[1] != len(self.l1features):
            raise ValueError(f"Layer1 Model2 input must be 2D with {len(self.l1features)} ordered features; got {x.shape}")
        if len(x) < 1:
            raise ValueError('Layer1 Model2 requires at least one valid feature row.')
        raw_history=x[-self.l1seq:].copy()
        scaled_history=self.l1scaler.transform(raw_history)
        # Match source_training/layer1/train_layer1_lstm.py:create_sequences:
        # short causal histories are left-padded with the earliest available
        # transformed observation. This removes the live 30-row wait without
        # changing the trained LSTM's fixed sequence tensor shape.
        if len(scaled_history) < self.l1seq:
            pad=np.repeat(scaled_history[:1], self.l1seq-len(scaled_history), axis=0)
            x=np.concatenate([pad, scaled_history], axis=0)
        else:
            x=scaled_history
        raw_sequence=raw_history
        self.last_l1_input_info={'feature_names':list(self.l1features),'sequence_length':int(self.l1seq),
            'tensor_shape':[1,int(self.l1seq),int(len(self.l1features))],
            'raw_sequence':raw_sequence.astype(float).tolist(),
            'available_history_rows':int(len(raw_history)),
            'scaled_sequence':np.asarray(x,dtype=float).tolist()}
        with torch.no_grad(): p=float(torch.sigmoid(self.l1lstm(torch.tensor(x,dtype=torch.float32).unsqueeze(0))).item())
        return p,p>=self.l1threshold
    def predict_l2_rf(self,feature_matrix,feature_order):
        b=self.l2rf; names=b['feature_order']; X=np.asarray(feature_matrix,dtype=float)
        # RF was fitted on an unnamed NumPy matrix; preserve the trained order and
        # pass an ndarray at inference to match training representation exactly.
        X=X[:,[feature_order.index(f) for f in names]]
        p=self.l2rf['model'].predict_proba(X)[:,1]; return p,p>=float(b['threshold'])
    def predict_l2_sage(self,feature_matrix,feature_order,flagmask):
        ck=self.l2checkpoint; scaler=self.l2scaler; X=np.asarray(feature_matrix,float); names=list(feature_order)
        cont=scaler['continuous_features']; identity=scaler['identity_features'];
        # scaler was fit only on continuous features in their own order
        idx=[names.index(f) for f in cont]; X[:,idx]=scaler['scaler'].transform(X[:,idx])
        e=torch.as_tensor(ck['edge_index'],dtype=torch.long); x=torch.tensor(X,dtype=torch.float32).unsqueeze(0)
        scored=np.flatnonzero(np.asarray(flagmask,dtype=bool)); probs=np.zeros(X.shape[0],dtype=float)
        self.last_l2_input_info={'node_order':list(self.l2services),'feature_order':list(names),
            'tensor_shape':[1,int(X.shape[0]),int(X.shape[1])], 'scaled_matrix':X.astype(float).tolist(),
            'edge_index':e.cpu().numpy().tolist(),'scored_node_indices':scored.astype(int).tolist(),
            'scored_services':[self.l2services[int(i)] for i in scored]}
        if len(scored):
            with torch.no_grad():
                z=F.relu(self.l2sage.conv1(x,e)); z=self.l2sage.dropout(z); z=F.relu(self.l2sage.conv2(z,e)); z=self.l2sage.dropout(z)
                selected=z[:,scored,:]; logits=self.l2sage.node_head(selected).squeeze(-1); p=torch.sigmoid(logits).squeeze(0).cpu().numpy()
            probs[scored]=p
        return probs
    def predict_l3_hgb(self,features):
        b=self.l3hgb; names=b['feature_columns']; X=pd.DataFrame([[features.get(n,np.nan) for n in names]],columns=names); p=float(b['pipeline'].predict_proba(X)[0,1]); return p,p>=float(b.get('threshold',.5))
    def predict_tinybert(self,text):
        max_len=int(getattr(self,'l3max_length',256)); overlap=int(getattr(self,'l3overlap',32)); special=self.tok.num_special_tokens_to_add(pair=False); payload=max_len-special
        if payload<=0 or overlap<0 or overlap>=payload: raise ValueError(f'Invalid TinyBERT chunk settings max_length={max_len}, overlap={overlap}')
        step=payload-overlap
        ids=self.tok.encode(text,add_special_tokens=False,truncation=False); chunks=[]
        for st in range(0,max(1,len(ids)),step):
            part=ids[st:st+payload]
            if not part: break
            chunks.append([self.tok.cls_token_id]+part+[self.tok.sep_token_id])
            if st+payload>=len(ids): break
        chunk_hashes=[]
        for ch in chunks:
            mask=[1]*len(ch); pad=max_len-len(ch); padded_ids=ch+[self.tok.pad_token_id]*pad; padded_mask=mask+[0]*pad
            chunk_hashes.append({'input_ids_sha256':hashlib.sha256(np.asarray(padded_ids,dtype=np.int64).tobytes()).hexdigest(),
                'attention_mask_sha256':hashlib.sha256(np.asarray(padded_mask,dtype=np.int64).tobytes()).hexdigest()})
        self.last_tinybert_input_info={
            'token_count':int(len(ids)), 'chunk_count':int(len(chunks)),
            'max_length':int(max_len), 'overlap':int(overlap),
            'input_ids_shape':[1,int(max_len)], 'attention_mask_shape':[1,int(max_len)],
            'chunk_tensor_hashes':chunk_hashes,
        }
        logits=[]
        with torch.no_grad():
            for ch in chunks:
                att=[1]*len(ch); pad=max_len-len(ch); ch=ch+[self.tok.pad_token_id]*pad; att=att+[0]*pad
                o=self.tinybert(input_ids=torch.tensor([ch],device=self.device),attention_mask=torch.tensor([att],device=self.device)); logits.append(o.logits[0].cpu().numpy())
        if not logits: return 0.0,False
        mean=np.mean(np.vstack(logits),axis=0); exp=np.exp(mean-mean.max()); p=float(exp[1]/exp.sum()); return p,p>=self.l3threshold

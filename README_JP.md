# Olist Data Platform — ブラジルEC 売上分析基盤

**このプロジェクトで示すこと:** Microsoft Fabric 上で、生データからデータウェアハウスを自分で設計・構築(エンドツーエンド)。正しいディメンショナルモデリングとデータ品質の担保を重視しています。👉 各設計判断の理由は **[Key Design Decisions](#key-design-decisions)** を参照。

Microsoft Fabric を用いて、ブラジルのEコマースデータ（Olist）から **Fact Constellation（ギャラクシースキーマ）** を設計・実装し、Medallion アーキテクチャ（Bronze / Silver / Gold）で構築したエンドツーエンドのデータ分析基盤です。

> 本プロジェクトの主眼は「分析」そのものではなく、**初めて自分でデータモデル（Fact Constellation）を設計・実装すること**にあります。過去3本のポートフォリオ（OECD / World Bank / European Tourism）が「既に国×年で整ったデータに合わせて Fact/Dim を作る」ものだったのに対し、本作は **生データの構造を読み解き、粒度の異なる複数の事実をどうモデル化するかを、ゼロから設計** しています。

---

## アーキテクチャ

```
[Bronze]  生CSV (Files エリアに配置)
   │  PySpark: 型変換・クレンジング
[Silver]  汎用的にクレンジングされた Delta テーブル（正規化寄り）
   │  PySpark: 分析目的に合わせて結合・集約・非正規化
[Gold]    Fact Constellation（分析用に組んだスタースキーマ群）
   │  Direct Lake
[Power BI] セマンティックモデル + ダッシュボード
```

- **Bronze**: Kaggle の Olist データセット（9 CSV）を Fabric Lakehouse の `Files/Bronze/` に配置
- **Silver**: 「いつでも使える汎用的にきれいなデータ」。型を厳密に定義し、Delta テーブル化
- **Gold**: 「特定の分析目的のために組み立てた構造」。あえて非正規化も行う
- パイプライン（`NB_Bronze_to_Silver` → `NB_Silver_to_Gold`）で自動実行

![Pipeline](assets/pipeline.png)

---

## データモデル（Fact Constellation）

粒度の異なる4つの Fact を、`dim_order` を中心ハブとするスタースキーマで疎結合に構成しています。

### Fact（4テーブル）

| テーブル | 粒度 | 主な指標 |
|---|---|---|
| `fact_order_items` | 商品明細単位（分析の主役） | price, freight_value, total_value |
| `fact_orders` | 注文単位 | 各種日付、注文ステータス |
| `fact_payments` | 支払い単位 | payment_value, 支払い方法 |
| `fact_reviews` | レビュー単位（注文と0対1） | review_score |

### Dimension / ハブ / ブリッジ

- `dim_order` … order_id のみを持つ**中心ハブ**（全 Fact を束ねる）
- `dim_seller`, `dim_product`, `dim_product_category`
- `dim_customer` … customer_unique_id のみの顧客マスタ
- `bridge_customer` … customer_id ⇄ customer_unique_id の対応表
- `dim_geolocation_customer` / `dim_geolocation_seller` … ロールプレイングディメンション
- `dim_date_order` / `dim_date_delivery` … ロールプレイングディメンション

![Semantic Model](assets/semantic_model.png)

---

## 主要な設計判断

### 1. 中心ハブ `dim_order` の導入
粒度の異なる複数の Fact を直接繋ぐと、多対多の結合でファンアウト（行の膨張）や集計の曖昧さが生じます。order_id のみを持つ一意なハブ `dim_order` を中心に据えることで、循環参照とファンアウトを防ぎ、Fact 間分析（例:「特定商品を買った人の支払い方法」）を可能にしました。

### 2. `dim_customer` から住所を除外
当初は住所（都市・州・郵便番号）を顧客マスタに含めましたが、同一顧客（customer_unique_id）が注文ごとに異なる住所で登録され、**256件の重複**が発生。「住所は顧客固有の属性ではなく、注文ごとの送り先」と判断し、住所を除外して customer_unique_id のみのクリーンなマスタとしました。

### 3. ジオロケーションの集約とロールプレイング
geolocation は1郵便番号あたり約50件の座標を持つため、そのまま結合すると**約50倍のファンアウト**が発生。郵便番号ごとに緯度経度を平均集約し、1郵便番号=1行にしました。また、顧客用・販売者用の2つにコピーして、リレーションの曖昧さを回避（ロールプレイングディメンション）。列名は共通のまま維持し、「Dim は独立したマスタであり、結合相手の都合で列名を変えない」という原則を適用しています。

### 4. 分析用テーブルへの意図的な非正規化
売上分析の主役 `fact_order_items` に、注文日（date型）と顧客の郵便番号を**直接持たせました**。これは、フィルターがハブを経由すると経路上のリレーション方向（Single）によって伝播しない問題を、経路を短縮して解決するためです。ディメンショナルモデリングの定石に沿った、読み取り速度と明快さを優先した意図的な非正規化です。

---

## 技術的な学び

- **Delta のスキーマ上書き**: `overwrite` はデフォルトでデータのみ置換し、スキーマ（列構成）は保持する。列の増減を反映するには `.option("overwriteSchema", "true")` が必須。列を減らしたのに古い列が残る「幽霊列」問題で体得。
- **郵便番号の型**: 先頭0が欠落すると地理結合が失敗するため、読み込み時点で文字列型を明示（一度失うと復元不可能なため予防的に対処）。
- **自由記述テキストのパース**: レビューコメント内のカンマ・改行・引用符に対応するため、`multiLine=True, quote, escape` を指定。
- **ファンアウトの検知**: 結合前に `count` と `distinct().count()` を突き合わせ、キーの一意性を実データで検証（思い込みで進めない）。
- **データ品質チェックの組み込み**: dim/ハブには一意性チェック（異常時は例外送出）、全テーブルに行数ログを実装。パイプライン実行のたびに監視できる状態に。

---

## データ取得の自動化（検証）

データ取得（Extract）層の自動化として、**Dataflow Gen2** による外部データ取得を検証しました。GitHub に配置した CSV の raw URL を Web API コネクタで取得し、Lakehouse に Delta テーブルとして保存する処理を実装。取得時に郵便番号を文字列型として明示し、先頭0の保持も確認しています。作成した Dataflow はパイプラインの先頭ステップに組み込み、`データ取得 → Silver 変換 → Gold 変換` を一気通貫でオーケストレーションできる構成としました。

本データセットは静的な過去データであるため、全 CSV を Gen2 経由の本番フローへ移行する実利は薄いと判断し、代表テーブル1本での検証にとどめています。日次で更新されるデータであれば、Gen2 を本番の取得層として組み込む想定です。

---

## 分析ダッシュボード

Power BI（Direct Lake）で構築した売上分析ダッシュボード。時間軸・商品軸・地域軸から売上を俯瞰できます。

![Dashboard](assets/dashboard.png)

**主な指標（KPI）**: 総売上 $15.84M / 総注文数 99,441 / 総顧客数 96,096 / 平均レビュースコア 4.09

**主な洞察**:
- 売上は2016年後半の立ち上げから2018年にかけて成長。2017年11月にピーク（ブラックフライデー）
- カテゴリ別では health_beauty, watches_gifts, bed_bath_table が上位
- 州別ではサンパウロ（SP）が突出（2位RJの約3倍）。ブラジルの経済地理を反映

> ※ データ範囲は2016-09〜2018-10。末尾月は集計期間が不完全なため、推移グラフでは除外して表示。

---

## 使用技術

- **Microsoft Fabric**: Lakehouse, Notebooks, Data Pipeline, Dataflow Gen2, Power BI
- **PySpark**: Bronze→Silver→Gold の変換処理
- **Delta Lake**: OneLake 上のテーブル形式
- **Power BI**: セマンティックモデル, DAX, Direct Lake
- **データ**: [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

---

## リポジトリ構成

```
olist-data-platform/
├── assets/                     スクリーンショット（ダッシュボード・パイプライン・モデル）
├── data/                       元データ（Olist CSV）
├── NB_Bronze_to_Silver.ipynb   Bronze→Silver 変換ノートブック
├── NB_Silver_to_Gold.ipynb     Silver→Gold 変換ノートブック
├── Olist_Report.pbix           Power BI レポート
├── README.md                   英語版
└── README_JP.md                日本語版（本ファイル）
```

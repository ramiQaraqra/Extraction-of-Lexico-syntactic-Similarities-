# Extraction of Lexico-Syntactic Similarities (DIRT Implementation)

This project implements a distributed pipeline using **Hadoop MapReduce** and **AWS EMR** to discover inference rules from text. It is based on the **DIRT (Discovery of Inference Rules from Text)** algorithm concepts, extracting dependency paths from N-grams and calculating the semantic similarity between them.

## 📋 Project Overview

The system processes a large corpus of parsed N-grams to:
1.  **Extract** lexico-syntactic paths (e.g., `X solve Y`).
2.  **Calculate** statistical features (Mutual Information) for the slots ($X$ and $Y$) of these paths.
3.  **Compute** similarity scores between pairs of paths.
4.  **Evaluate** the results against a Gold Standard dataset (Positive and Negative predictors).

## 🛠️ Tech Stack

* **Language:** Java 8
* **Build Tool:** Maven
* **Framework:** Apache Hadoop (MapReduce)
* **Cloud Provider:** AWS EMR (Elastic MapReduce), S3
* **Libraries:** * `hadoop-client` / `hadoop-common` (3.3.4)
    * `aws-java-sdk` (1.11.1000)

## 🏗️ Architecture: The 4-Step Pipeline

The `DirtDriver` class orchestrates four sequential MapReduce jobs:

### **Job 1: Path Extraction (`Job1PathExtraction`)**
* **Input:** Syntactic N-grams (Google N-Grams format).
* **Logic:** Parses tokens, POS tags, and dependencies. It extracts dependency paths connecting a noun $X$ to a noun $Y$ via a verb root.
* **Output:** `Path \t SlotX \t Word` and `Path \t SlotY \t Word`.

### **Job 2: Marginal Totals (`Job2MarginalTotals`)**
* **Input:** Output of Job 1.
* **Logic:** Aggregates counts to calculate the marginal totals required for MI calculation.
* **Output:** Counts for triples $(Path, Slot, Word)$, pairs $(Path, Slot)$, and slots.

### **Job 3: MI Calculation (`Job3MICalculator`)**
* **Input:** Output of Job 2.
* **Logic:** Calculates the **Mutual Information (MI)** score for every $(Path, Slot, Word)$ triple.
    * *Formula:* $MI = \log \frac{Count(p, s, w) \times Total}{Count(p, s) \times Count(s, w)}$
* **Output:** Feature vectors for every path.

### **Job 4: Similarity & Evaluation (`Job4Similarity`)**
* **Input:** Output of Job 3 + **Cache Files** (Positive/Negative Predictors).
* **Logic:** 1. Loads "Gold Standard" pairs from distributed cache (files like `positive-preds.txt`).
    2. Calculates the similarity between the paths in the gold standard using the feature vectors from Job 3.
    3. Assigns a binary label (1 for Positive, 0 for Negative) based on the source file.
* **Output:** `Path1 \t Path2 \t SimilarityScore \t Label`

## 🚀 Getting Started

### Prerequisites
* Java Development Kit (JDK) 1.8
* Apache Maven 3.x
* An active AWS Account with S3 and EMR permissions.

### Build the Project
Compile the project and generate the JAR file using Maven:
This will create assignment3.jar in the target/ directory.

Configuration
AWS Credentials: Create a file at src/main/resources/AwsCredentials.properties with your keys:
```
Properties
aws_access_key_id=YOUR_ACCESS_KEY
aws_secret_access_key=YOUR_SECRET_KEY
aws_session_token=YOUR_SESSION_TOKEN (Optional)
```
S3 Bucket Setup: Open `src/main/java/com/DSP/ass3/EmrLauncher.java` and update the `BUCKET_BASE` constant to match your S3 bucket:
```
java
private static final String BUCKET_BASE = "s3://your-unique-bucket-name/";
```
### Ensure your bucket contains:

* `assignment3.jar `(The built artifact)

* `positive-preds.txt` (Validation set)

* `negative-preds.txt` (Validation set)

### ☁️ Running on AWS EMR
The project includes an EMR Launcher to programmatically spin up a cluster and submit the job.

1. Upload Artifacts: Upload your built JAR and validation text files to your S3 bucket.

1. Run the Launcher: Execute the EmrLauncher class. It performs the following:

    * Configures an EMR cluster (default: 8 instances of M4Large).

    * Sets up the step configuration with arguments: <InputPaths> <OutputPath> <PosPreds> <NegPreds>.

2. Submits the job flow to AWS.
```bash

java -cp target/assignment3.jar com.DSP.ass3.EmrLauncher
```
Note: The input paths for the corpus are loaded from a local file specified in EmrLauncher (variable `linksFilePath`), which is passed as a comma-separated string to the cluster.

📂 Output Format
The final output (`Job 4`) is a text file where each line represents a scored pair:
```
Plaintext

<Path_1>    <Path_2>    <Similarity_Score>    <Label>
```
***Path_1 / Path_2**: The dependency paths being compared (e.g., X solve Y).

***Similarity_Score**: A float representing semantic similarity.

***Label**: 1 if the pair was in the positive validation set, 0 if in the negative set.


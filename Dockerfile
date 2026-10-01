FROM python:3.10-slim

WORKDIR /app

# Server အတွက် လိုအပ်သော FFmpeg ကို ထည့်သွင်းခြင်း
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# Requirements များ install လုပ်ခြင်း
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Project ဖိုင်အားလုံး ကူးယူခြင်း
COPY . .

# Hugging Face သတ်မှတ် Port
EXPOSE 7860

# FastAPI Server စတင် Run ခြင်း
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "10000"]
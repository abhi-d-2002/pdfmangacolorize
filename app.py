import os
from flask import Flask, request, render_template, send_file, Response, jsonify
from werkzeug.utils import secure_filename
from pdf2image import convert_from_path
import img2pdf
import numpy as np
from PIL import Image
import tempfile
import shutil
import base64
from io import BytesIO
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

app = Flask(__name__)
app.config['UPLOAD_FOLDER'] = 'uploads'
app.config['MAX_CONTENT_LENGTH'] = 16 * 1024 * 1024  # 16MB max file size

# Ensure upload folder exists
os.makedirs(app.config['UPLOAD_FOLDER'], exist_ok=True)

# Colab server URL - replace with your ngrok URL from Colab
COLAB_SERVER = "https://XXX-XX-XXX-XXX-XX.ngrok.io"  # Replace this with your actual ngrok URL

def process_page(args):
    image, temp_dir, index = args
    
    # Convert image to base64
    buffered = BytesIO()
    image.save(buffered, format="PNG")
    img_str = base64.b64encode(buffered.getvalue()).decode()
    
    # Send to Colab for processing
    try:
        response = requests.post(
            f"{COLAB_SERVER}/colorize",
            json={'image': img_str},
            timeout=30
        )
        response.raise_for_status()
        result = response.json()
        
        if result['status'] != 'success':
            raise Exception(result.get('message', 'Processing failed'))
        
        # Save the colorized image
        colorized_data = base64.b64decode(result['colorized_image'])
        colorized_image = Image.open(BytesIO(colorized_data))
        output_path = os.path.join(temp_dir, f'page_{index}.png')
        colorized_image.save(output_path)
        
        return {
            'index': index,
            'output_path': output_path,
            'preview': result['preview']
        }
    except requests.exceptions.RequestException as e:
        raise Exception(f"Failed to process page {index}: {str(e)}")

def image_to_base64(image):
    buffered = BytesIO()
    image.save(buffered, format="PNG")
    return base64.b64encode(buffered.getvalue()).decode()

@app.route('/', methods=['GET'])
def home():
    return render_template('index.html')

import uuid

# Store active jobs
jobs = {}

@app.route('/process', methods=['POST'])
def process_file():
    if 'file' not in request.files:
        return jsonify({'error': 'No file part'}), 400
    file = request.files['file']
    if file.filename == '':
        return jsonify({'error': 'No selected file'}), 400
    if not file.filename.lower().endswith('.pdf'):
        return jsonify({'error': 'Only PDF files are allowed'}), 400

    try:
        # Create temporary directory for processing
        temp_dir = tempfile.mkdtemp()
        # Save uploaded PDF
        pdf_path = os.path.join(temp_dir, 'input.pdf')
        file.save(pdf_path)

        # Create a unique job ID
        job_id = str(uuid.uuid4())
        jobs[job_id] = {
            'temp_dir': temp_dir,
            'pdf_path': pdf_path,
            'status': 'pending'
        }

        return jsonify({'job_id': job_id})

    except Exception as e:
        if 'temp_dir' in locals():
            shutil.rmtree(temp_dir)
        return jsonify({'error': str(e)}), 500

@app.route('/stream/<job_id>')
def stream(job_id):
    if job_id not in jobs:
        return 'Job not found', 404

    job = jobs[job_id]
    
    def generate():
        try:
            # Convert PDF to images
            pages = convert_from_path(job['pdf_path'])
            total_pages = len(pages)
            
            # Prepare arguments for parallel processing
            process_args = [(page, job['temp_dir'], i) for i, page in enumerate(pages)]
            
            # Use ThreadPoolExecutor for concurrent HTTP requests
            max_workers = 4  # Limit concurrent requests to Colab
            
            # Process pages in parallel
            colorized_pages = []
            completed_pages = 0
            
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                # Submit all tasks
                future_to_page = {executor.submit(process_page, args): args[2] for args in process_args}
                
                # Process results as they complete
                for future in as_completed(future_to_page):
                    result = future.result()
                    index = result['index']
                    output_path = result['output_path']
                    preview_base64 = result['preview']
                    
                    # Add to colorized pages in correct order
                    colorized_pages.append((index, output_path))
                    completed_pages += 1
                    
                    # Send progress update and preview
                    progress_data = {
                        'progress': (completed_pages) / total_pages * 100,
                        'current_page': completed_pages,
                        'total_pages': total_pages,
                        'preview': preview_base64
                    }
                    yield f"data: {json.dumps(progress_data)}\n\n"
            
            # Sort pages by index
            colorized_pages.sort(key=lambda x: x[0])
            colorized_pages = [path for _, path in colorized_pages]

            # Combine colorized pages into PDF
            output_pdf = os.path.join(job['temp_dir'], 'colorized.pdf')
            with open(output_pdf, 'wb') as f:
                f.write(img2pdf.convert(colorized_pages))

            # Update job status
            jobs[job_id]['status'] = 'complete'
            jobs[job_id]['output_pdf'] = output_pdf

            # Send completion message with PDF path
            yield f"data: {json.dumps({'status': 'complete', 'pdf_path': output_pdf})}\n\n"

        except Exception as e:
            jobs[job_id]['status'] = 'error'
            jobs[job_id]['error'] = str(e)
            yield f"data: {json.dumps({'status': 'error', 'message': str(e)})}\n\n"
            raise e

    return Response(generate(), mimetype='text/event-stream')

@app.route('/download/<job_id>')
def download_file(job_id):
    if job_id not in jobs:
        return 'Job not found', 404
        
    job = jobs[job_id]
    if 'output_pdf' not in job:
        return 'PDF not ready', 400
        
    try:
        pdf_path = job['output_pdf']
        if not os.path.exists(pdf_path):
            return 'PDF file not found', 404
            
        return send_file(
            pdf_path,
            mimetype='application/pdf',
            as_attachment=True,
            download_name='colorized_manga.pdf'
        )
    finally:
        # Clean up temp directory after download
        temp_dir = job['temp_dir']
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir)
            del jobs[job_id]

if __name__ == '__main__':
    app.run(debug=True)

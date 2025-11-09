from flask import Flask, request, jsonify, render_template
from flask_sqlalchemy import SQLAlchemy
from datetime import datetime
from config import DB_URI  # Example: DB_URI = "mysql+pymysql://root:password@localhost/kafka_admin"

app = Flask(__name__)
app.config["SQLALCHEMY_DATABASE_URI"] = DB_URI
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False

db = SQLAlchemy(app)

# ----------------- MODELS -----------------
class Topic(db.Model):
    __tablename__ = "topics"
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(100), unique=True, nullable=False)
    status = db.Column(db.Enum('pending','approved','active','inactive'), default='pending')
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class UserSubscription(db.Model):
    __tablename__ = "user_subscriptions"
    id = db.Column(db.Integer, primary_key=True)
    user = db.Column(db.String(50), nullable=False)
    topic_name = db.Column(db.String(100), db.ForeignKey("topics.name"), nullable=False)
    subscribed_at = db.Column(db.DateTime, default=datetime.utcnow)

# ----------------- ROUTES -----------------

# --- FRONTEND ---
@app.route('/')
def index():
    return render_template('index.html')

# --- TOPICS ---
@app.route("/topics", methods=["GET"])
def get_all_topics():
    """
    This is for the Admin Dashboard.
    It includes the caching fix.
    """
    topics = Topic.query.all()
    
    # 1. Create a response object first
    response = jsonify([{"name": t.name, "status": t.status} for t in topics])
    
    # 2. FIX 1: Add cache-control headers
    response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    
    # 3. Return the modified response
    return response

# --- FIX 2: Add endpoint for Consumers ---
@app.route("/topics/active", methods=["GET"])
def get_active_topics():
    """
    This is the new endpoint for your Consumers
    to get only active topics. This stops the 404 errors.
    """
    try:
        topics = Topic.query.filter_by(status='active').all()
        # Return a simple list of topic names
        return jsonify([t.name for t in topics])
    except Exception as e:
        return jsonify({"error": str(e)}), 500
# --- END OF FIX 2 ---

@app.route("/add_topic", methods=["POST"])
def add_topic():
    data = request.get_json()
    topic_name = data.get("topic_name")

    if not topic_name:
        return jsonify({"error": "Missing topic_name"}), 400

    topic = Topic.query.filter_by(name=topic_name).first()

    if not topic:
        new_topic = Topic(name=topic_name, status="pending")
        db.session.add(new_topic)
        db.session.commit()
        return jsonify({"message": "New topic request created", "status": "pending"})
    elif topic.status == "inactive":
        # This was a bug in your original code. 
        # Reactivating should go to 'pending', not 'active'.
        # The new /activate_topic route handles this.
        topic.status = "pending" 
        db.session.commit()
        return jsonify({"message": "Topic reactivated, pending approval", "status": "pending"})
    elif topic.status == "pending":
        return jsonify({"message": "Topic pending admin approval", "status": "pending"})
    else:
        return jsonify({"message": "Topic already active or approved", "status": topic.status})

@app.route("/approve_topic", methods=["POST"])
def approve_topic():
    data = request.get_json()
    topic_name = data.get("topic_name")
    topic = Topic.query.filter_by(name=topic_name).first()
    if not topic:
        return jsonify({"error": "Topic not found"}), 404

    topic.status = "approved"
    db.session.commit()
    return jsonify({"message": "Topic approved", "status": "approved"})

@app.route("/reject_topic", methods=["POST"])
def reject_topic():
    data = request.get_json()
    topic_name = data.get("topic_name")
    topic = Topic.query.filter_by(name=topic_name).first()
    if not topic:
        return jsonify({"error": "Topic not found"}), 404

    topic.status = "inactive"
    db.session.commit()
    return jsonify({"message": "Topic rejected / inactivated", "status": "inactive"})

@app.route("/update_topic_status", methods=["POST"])
def update_topic_status():
    data = request.get_json()
    topic_name = data.get("topic_name")
    status = data.get("status")

    if status not in ['pending','approved','active','inactive']:
        return jsonify({"error": "Invalid status"}), 400

    topic = Topic.query.filter_by(name=topic_name).first()
    if not topic:
        return jsonify({"error": "Topic not found"}), 404

    topic.status = status
    db.session.commit()
    return jsonify({"message": f"Topic status updated to {status}"})
    

# --- FIX 4: Add function to re-activate ---
# --- ADD THIS NEW FUNCTION ---
@app.route("/activate_topic", methods=["POST"])
def activate_topic():
    """
    Sets an 'inactive' topic back to 'pending' for re-approval.
    """
    data = request.get_json()
    topic_name = data.get("topic_name")
    topic = Topic.query.filter_by(name=topic_name).first()
    if not topic:
        return jsonify({"error": "Topic not found"}), 404

    # Set status back to pending
    topic.status = "pending"
    db.session.commit()
    return jsonify({"message": "Topic re-activated and is pending approval", "status": "pending"})
# --- END OF NEW FUNCTION ---


# --- USER SUBSCRIPTIONS ---
@app.route("/subscribe", methods=["POST"])
def subscribe():
    data = request.get_json()
    user = data.get("user")
    topic_name = data.get("topic_name")

    if not (user and topic_name):
        return jsonify({"error": "Missing user or topic_name"}), 400

    topic = Topic.query.filter_by(name=topic_name, status="active").first()
    if not topic:
        return jsonify({"error": "Topic not active or not found"}), 400

    existing = UserSubscription.query.filter_by(user=user, topic_name=topic_name).first()
    if existing:
        return jsonify({"message": "Already subscribed"})

    sub = UserSubscription(user=user, topic_name=topic_name)
    db.session.add(sub)
    db.session.commit()
    return jsonify({"message": f"{user} subscribed to {topic_name}"})

@app.route("/subscriptions/<user>", methods=["GET"])
def get_user_subscriptions(user):
    subs = UserSubscription.query.filter_by(user=user).all()
    return jsonify([s.topic_name for s in subs])


# --- FIX 3: Add endpoint for Dashboard Subscription list ---
@app.route("/subscriptions", methods=["GET"])
def get_all_subscriptions():
    """
    Provides a complete list of all user subscriptions.
    This is for the main dashboard.
    """
    try:
        subs = UserSubscription.query.all()
        # Return a list of all subscription pairs
        return jsonify([{"user": s.user, "topic_name": s.topic_name} for s in subs])
    except Exception as e:
        return jsonify({"error": str(e)}), 500
# --- END OF FIX 3 ---

# ----------------- RUN -----------------
if __name__ == "__main__":
    with app.app_context():
        db.create_all()  # Create tables if they don't exist
    app.run(host="0.0.0.0", port=5000, debug=True)

class TractorStateManager:
    def __init__(self):
        self.states = {}
    
    def update_state(self, tractor_id, state):
        """Update the latest state for a tractor"""
        self.states[tractor_id] = state
    
    def get_latest_state(self, tractor_id):
        """Get the latest state of a specific tractor"""
        return self.states.get(tractor_id)
    
    def validate_command(self, command):
        """Validate if command is valid"""
        valid_commands = {"start", "stop", "pause", "resume"}
        return command.lower() in valid_commands
    
    def detect_anomaly(self, tractor_id, value, threshold=100):
        """Detect anomaly if value exceeds threshold"""
        if value > threshold:
            return {
                "anomaly": True,
                "tractor_id": tractor_id,
                "value": value,
                "message": f"High value detected: {value}"
            }
        return {"anomaly": False}


if __name__ == "__main__":
    manager = TractorStateManager()
    
    # Example usage
    manager.update_state("tractor_01", {"speed": 25, "fuel": 80})
    print(manager.get_latest_state("tractor_01"))
    
    print(manager.validate_command("start"))
    print(manager.validate_command("invalid"))
    
    print(manager.detect_anomaly("tractor_01", 150))
    print(manager.detect_anomaly("tractor_01", 50))